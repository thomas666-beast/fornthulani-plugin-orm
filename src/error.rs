use fornthulani::ThulaniError;

#[derive(Debug, Clone)]
pub enum OrmError {
    /// A bad identifier, operator or argument. Almost always a programming
    /// error — or a client-controlled value (sort column, ...) that was not
    /// whitelisted.
    Invalid(String),
    /// The database failed. The message may contain SQL: it is logged, never
    /// sent to a client.
    Db(String),
    /// A UNIQUE / NOT NULL / FOREIGN KEY / CHECK constraint was violated.
    Constraint(String),
    NotFound(String),
    /// Your own code (a model hook or an observer) refused the change, e.g.
    /// "paid orders can not be deleted". The message is written by you and
    /// **is** sent to the client, with `422`.
    Rejected(String),
    /// `Db::set` was never called.
    NoConnection,
}

pub type OrmResult<T> = Result<T, OrmError>;

impl std::fmt::Display for OrmError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OrmError::Invalid(m) => write!(f, "invalid query: {m}"),
            OrmError::Db(m) => write!(f, "database error: {m}"),
            OrmError::Constraint(m) => write!(f, "constraint violation: {m}"),
            OrmError::NotFound(m) => write!(f, "not found: {m}"),
            OrmError::Rejected(m) => write!(f, "rejected: {m}"),
            OrmError::NoConnection => write!(f, "no database connection (call Db::set first)"),
        }
    }
}

impl std::error::Error for OrmError {}

/// So controllers can use `?` on ORM calls.
///
/// * `NotFound` -> 404
/// * `Constraint` -> 409 (generic text: constraint names reveal schema)
/// * `Invalid` -> 400 (generic text)
/// * `Rejected` -> 422 with your message
/// * everything else -> 500, details logged by the framework, not sent
impl From<OrmError> for ThulaniError {
    fn from(e: OrmError) -> Self {
        match e {
            OrmError::NotFound(m) => ThulaniError::NotFound(m),
            OrmError::Rejected(m) => ThulaniError::Unprocessable(m),
            OrmError::Constraint(m) => {
                eprintln!("[fornthulani-orm] constraint violation: {m}");
                ThulaniError::Conflict("the request conflicts with existing data".into())
            }
            OrmError::Invalid(m) => {
                eprintln!("[fornthulani-orm] invalid query: {m}");
                ThulaniError::BadRequest("invalid query parameter".into())
            }
            other => ThulaniError::Internal(other.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_mapping() {
        let s = |e: OrmError| ThulaniError::from(e).status().0;
        assert_eq!(s(OrmError::NotFound("x".into())), 404);
        assert_eq!(s(OrmError::Constraint("users_email_key".into())), 409);
        assert_eq!(s(OrmError::Invalid("x".into())), 400);
        assert_eq!(
            s(OrmError::Rejected("paid orders can not be deleted".into())),
            422
        );
        assert_eq!(s(OrmError::Db("syntax error at SELECT".into())), 500);
    }

    #[test]
    fn rejected_message_reaches_the_client_but_db_errors_do_not() {
        let r = ThulaniError::from(OrmError::Rejected("paid orders can not be deleted".into()))
            .into_response();
        assert!(String::from_utf8_lossy(&r.body).contains("paid orders can not be deleted"));
        let r = ThulaniError::from(OrmError::Db("password=hunter2".into())).into_response();
        assert!(!String::from_utf8_lossy(&r.body).contains("hunter2"));
    }
}
