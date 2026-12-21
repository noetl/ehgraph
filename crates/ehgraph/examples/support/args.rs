//! A minimal, strict `--name value` / `--switch` parser shared by the read-only
//! snapshot examples (included with `#[path]`; no CLI crate dependency).
//!
//! Every accepted name is declared by the caller: unknown flags, repeated flags,
//! positional arguments and a missing value are errors, never silently ignored.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

/// `--name value` options and `--switch` flags (both sets of names are given).
pub struct Args {
    opts: BTreeMap<String, String>,
    flags: BTreeSet<String>,
}

impl Args {
    /// Parses `raw` accepting only the `switches` (no value) and `options` (one
    /// value each) named; each may appear at most once.
    pub fn parse(raw: &[String], switches: &[&str], options: &[&str]) -> Result<Self, String> {
        let mut opts = BTreeMap::new();
        let mut flags = BTreeSet::new();
        let mut it = raw.iter();
        while let Some(token) = it.next() {
            let name = token
                .strip_prefix("--")
                .filter(|n| !n.is_empty())
                .ok_or_else(|| format!("unexpected argument {token:?}"))?;
            if switches.contains(&name) {
                if !flags.insert(name.to_string()) {
                    return Err(format!("--{name} given more than once"));
                }
            } else if options.contains(&name) {
                let value = it
                    .next()
                    .filter(|v| !v.starts_with("--"))
                    .ok_or_else(|| format!("--{name} needs a value"))?;
                if opts.insert(name.to_string(), value.clone()).is_some() {
                    return Err(format!("--{name} given more than once"));
                }
            } else {
                return Err(format!("unknown flag --{name}"));
            }
        }
        Ok(Self { opts, flags })
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.opts.get(name).map(String::as_str)
    }

    pub fn required(&self, name: &str) -> Result<&str, String> {
        self.get(name)
            .ok_or_else(|| format!("--{name} is required"))
    }

    pub fn path(&self, name: &str) -> Result<PathBuf, String> {
        self.required(name).map(PathBuf::from)
    }

    pub fn opt_path(&self, name: &str) -> Option<PathBuf> {
        self.get(name).map(PathBuf::from)
    }

    /// A number (`_` separators allowed), or `default` when absent.
    pub fn number<T: std::str::FromStr>(&self, name: &str, default: T) -> Result<T, String> {
        match self.get(name) {
            None => Ok(default),
            Some(text) => text
                .replace('_', "")
                .parse()
                .map_err(|_| format!("--{name}: {text:?} is not a number")),
        }
    }

    /// Like [`Self::number`], but zero is rejected (counts that must be positive).
    pub fn positive(&self, name: &str, default: usize) -> Result<usize, String> {
        match self.number(name, default)? {
            0 => Err(format!("--{name} must be greater than zero")),
            n => Ok(n),
        }
    }

    pub fn has(&self, name: &str) -> bool {
        self.flags.contains(name)
    }
}
