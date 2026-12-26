use super::{Database, secret_string};
use anyhow::{Context, Result, ensure};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde::Deserialize;
use std::path::Path;
use url::{Host, Url};

#[derive(Deserialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
pub(super) enum Settings {
    Sqlite { path: Option<String> },
    Postgres(Postgres),
}

impl Default for Settings {
    fn default() -> Self {
        Self::Sqlite { path: None }
    }
}

impl Settings {
    pub(super) fn resolve(self, base: &Path, data_dir: &Path) -> Result<Database> {
        match self {
            Self::Sqlite { path: None } => Ok(Database::Sqlite(data_dir.join("tg2s3.sqlite3"))),
            Self::Sqlite { path: Some(path) } => {
                ensure!(!path.trim().is_empty(), "database.path cannot be empty");
                Ok(Database::Sqlite(base.join(path)))
            }
            Self::Postgres(pg) => Ok(Database::Postgres(pg.resolve()?)),
        }
    }
}

#[derive(Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Postgres {
    #[serde(deserialize_with = "secret_string")]
    url: Option<String>,
    host: Option<String>,
    port: Option<u16>,
    name: Option<String>,
    user: Option<String>,
    #[serde(deserialize_with = "secret_string")]
    password: Option<String>,
    sslmode: Option<String>,
}

impl Postgres {
    fn resolve(mut self) -> Result<Url> {
        let url = if let Some(raw) = self.url.take() {
            ensure!(
                self == Self::default(),
                "database.url cannot be combined with individual PostgreSQL fields"
            );
            let url = Url::parse(&raw).context("invalid database.url")?;
            ensure!(
                matches!(url.scheme(), "postgres" | "postgresql")
                    && url.has_host()
                    && url.fragment().is_none()
                    && !url.path().trim_matches('/').is_empty()
                    && url.port() != Some(0),
                "database.url must be a PostgreSQL URL with a host and database name"
            );
            url
        } else {
            self.connection_url()?
        };
        url.as_str()
            .parse::<sqlx::postgres::PgConnectOptions>()
            .map_err(|_| {
                anyhow::anyhow!(
                    "invalid PostgreSQL settings, check database.url or database.sslmode"
                )
            })?;
        Ok(url)
    }

    fn connection_url(self) -> Result<Url> {
        let host = Host::parse(self.host.as_deref().unwrap_or("localhost"))
            .context("invalid database.host")?;
        let port = self.port.unwrap_or(5432);
        ensure!(port > 0, "database.port must be positive");
        let name = self
            .name
            .filter(|s| !s.trim().is_empty() && s != "." && s != "..")
            .context("PostgreSQL requires database.name")?;
        let user = self
            .user
            .filter(|s| !s.trim().is_empty())
            .context("PostgreSQL requires database.user")?;
        // Encode each component once. Raw passwords may contain @, /, # or %.
        let encode = |s: &str| utf8_percent_encode(s, NON_ALPHANUMERIC).to_string();
        let password = self
            .password
            .map(|s| format!(":{}", encode(&s)))
            .unwrap_or_default();
        let mut url = Url::parse(&format!(
            "postgresql://{}{password}@{host}:{port}/{}",
            encode(&user),
            encode(&name)
        ))?;
        if let Some(mode) = self.sslmode {
            url.query_pairs_mut().append_pair("sslmode", &mode);
        }
        Ok(url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    fn parse(fields: &str) -> Result<Database> {
        let input = format!("data_dir = 'storage'\n[database]\n{fields}");
        Ok(Config::parse(&input, Path::new("/srv"))?.database)
    }

    #[test]
    fn sqlite_paths_and_example() -> Result<()> {
        let example = include_str!("../../config.example.toml").replace("= \"\"", "= \"fixture\"");
        let config = Config::parse(&example, Path::new("/srv"))?;
        assert!(
            matches!(config.database, Database::Sqlite(p) if p == Path::new("/srv/data/tg2s3.sqlite3"))
        );
        assert!(
            matches!(parse("backend = 'sqlite'")?, Database::Sqlite(p) if p == Path::new("/srv/storage/tg2s3.sqlite3"))
        );
        assert!(
            matches!(parse("backend = 'sqlite'\npath = 'catalog.db'")?, Database::Sqlite(p) if p == Path::new("/srv/catalog.db"))
        );
        Ok(())
    }

    #[test]
    fn postgres_fields_preserve_credentials() -> Result<()> {
        let db = parse(
            "backend='postgres'\nuser='dev@corp'\nname='my db'\npassword='p%20:@/#? 密码'\nsslmode='require'",
        )?;
        assert_eq!(db.to_string(), "PostgreSQL");
        let Database::Postgres(url) = db else {
            panic!()
        };
        let opts = url.as_str().parse::<sqlx::postgres::PgConnectOptions>()?;
        assert_eq!(opts.get_username(), "dev@corp");
        assert_eq!(opts.get_database(), Some("my db"));
        assert_eq!(opts.get_host(), "localhost");
        assert_eq!(opts.get_port(), 5432);
        assert_eq!(url.query(), Some("sslmode=require"));
        assert_eq!(
            percent_encoding::percent_decode_str(url.password().unwrap()).decode_utf8()?,
            "p%20:@/#? 密码"
        );
        Ok(())
    }

    #[test]
    fn reject_ambiguous_or_incomplete_settings_without_secrets() {
        for key in ["db_path", "database_url"] {
            let input = format!("{key} = 'private'");
            let Err(error) = Config::parse(&input, Path::new("/srv")) else {
                panic!("silently ignored {key}")
            };
            assert!(!format!("{error:#}").contains("private"));
        }
        for fields in [
            "",
            "backend='other'",
            "backend='sqlite'\npath=' '",
            "backend='sqlite'\nurl='private'",
            "backend='postgres'\npath='old.db'",
            "backend='postgres'\nurl='postgresql://user:private@db/catalog'\nhost='db'",
            "backend='postgres'\nurl='postgresql://user:private@db'",
            "backend='postgres'\nurl='mysql://user:private@db/catalog'",
            "backend='postgres'\nurl='private'",
            "backend='postgres'\npassword='private'",
            "backend='postgres'\nname='foo'\npassword='private'",
            "backend='postgres'\nname='foo'\nuser='test'\nport=0",
            "backend='postgres'\nname='foo'\nuser='test'\nsslmode='invalid'",
            "backend='postgres'\npassword=12345678",
        ] {
            let Err(error) = parse(fields) else {
                panic!("accepted invalid database settings")
            };
            let message = format!("{error:#}");
            assert!(
                !message.contains("private") && !message.contains("12345678"),
                "{message}"
            );
        }
    }
}
