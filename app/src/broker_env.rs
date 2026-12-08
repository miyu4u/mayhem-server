use std::{collections::HashMap, env, ffi::OsString, fs, io};

/// Broker-only defaults, never installed into the process environment.
#[derive(Default)]
pub struct BrokerEnv(HashMap<String, String>);

impl BrokerEnv {
    pub fn load() -> io::Result<Self> {
        let invalid = || io::Error::other("could not read Broker .env");
        match fs::symlink_metadata(".env") {
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(_) => return Err(invalid()),
            Ok(_) => {}
        }
        if !fs::metadata(".env").map_err(|_| invalid())?.is_file() {
            return Err(invalid());
        }
        let mut defaults = Self::default();
        for entry in dotenvy::from_path_iter(".env").map_err(|_| invalid())? {
            let (key, value) = entry.map_err(|_| invalid())?;
            defaults.0.entry(key).or_insert(value);
        }
        Ok(defaults)
    }

    pub fn get(&self, key: &str) -> Option<OsString> {
        env::var_os(key).or_else(|| self.0.get(key).map(OsString::from))
    }
}
