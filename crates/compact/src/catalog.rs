//! The file catalog (`obs-index`) and the usage table (`obs-usage`), as the compaction uses them:
//! `DynamoDB` items, kept as typed attributes so the Rust worker writes exactly the Python one's items.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use async_trait::async_trait;

/// A `DynamoDB` attribute value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Attr {
    /// String.
    S(String),
    /// Number (as text).
    N(String),
    /// Binary.
    B(Vec<u8>),
    /// List.
    L(Vec<Attr>),
    /// Map.
    M(Item),
    /// String set.
    SS(BTreeSet<String>),
    /// Boolean.
    Bool(bool),
}

impl Attr {
    /// The string, if this is one.
    #[must_use]
    pub fn s(&self) -> Option<&str> {
        match self {
            Attr::S(s) => Some(s),
            _ => None,
        }
    }

    /// The number, if this is one.
    #[must_use]
    pub fn n(&self) -> Option<i128> {
        match self {
            Attr::N(n) => n.parse().ok(),
            _ => None,
        }
    }
}

/// An item: attribute name -> value.
pub type Item = BTreeMap<String, Attr>;

/// `S` attribute.
#[must_use]
pub fn s(v: impl Into<String>) -> Attr {
    Attr::S(v.into())
}

/// `N` attribute.
#[must_use]
pub fn n(v: impl std::fmt::Display) -> Attr {
    Attr::N(v.to_string())
}

/// An item's `pk` and `sk`.
#[must_use]
pub fn key_of(item: &Item) -> (String, String) {
    (
        item.get("pk").and_then(Attr::s).unwrap_or_default().to_owned(),
        item.get("sk").and_then(Attr::s).unwrap_or_default().to_owned(),
    )
}

/// When a put may overwrite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutIf {
    /// Always.
    Always,
    /// Only if no item has the key (`attribute_not_exists(pk)`).
    Absent,
    /// Only if absent or its `expires_at` is before this (a lease).
    AbsentOrExpired(i64),
}

/// The tables.
#[async_trait]
pub trait Catalog: Send + Sync {
    /// An item (consistent read).
    async fn get(&self, pk: &str, sk: &str) -> Result<Option<Item>, String>;
    /// Every item of a partition, by sort key (consistent).
    async fn query(&self, pk: &str) -> Result<Vec<Item>, String>;
    /// A partition's items with sort keys in `between` (inclusive) and, with `at_least`, whose
    /// string attribute is at least a value (a filter, as `max_ts >= :start`) -> (items, read
    /// units, 0 where unknown). `consistent`: a consistent read.
    async fn query_range(
        &self,
        pk: &str,
        between: Option<(&str, &str)>,
        at_least: Option<(&str, &str)>,
        consistent: bool,
    ) -> Result<(Vec<Item>, f64), String> {
        let _ = consistent;
        let items = self.query(pk).await?;
        Ok((
            items
                .into_iter()
                .filter(|it| {
                    let sk = it.get("sk").and_then(Attr::s).unwrap_or_default();
                    between.is_none_or(|(lo, hi)| lo <= sk && sk <= hi)
                        && at_least.is_none_or(|(k, v)| it.get(k).and_then(Attr::s).is_some_and(|x| x >= v))
                })
                .collect(),
            0.0,
        ))
    }
    /// Puts an item -> false when its condition failed.
    async fn put(&self, item: Item, cond: PutIf) -> Result<bool, String>;
    /// `ADD` numbers and string sets to an item (creating it).
    async fn add(&self, pk: &str, sk: &str, adds: Vec<(String, Attr)>) -> Result<(), String>;
    /// `SET` one attribute.
    async fn set(&self, pk: &str, sk: &str, name: &str, value: Attr) -> Result<(), String>;
    /// `SET` attributes if `when`'s attribute equals its value -> false when it didn't.
    async fn set_if(
        &self,
        pk: &str,
        sk: &str,
        sets: Vec<(String, Attr)>,
        when: (String, Attr),
    ) -> Result<bool, String>;
    /// Deletes an item (`owner`: only if its `owner` is that).
    async fn delete(&self, pk: &str, sk: &str, owner: Option<&str>) -> Result<(), String>;
    /// Puts many items.
    async fn batch_put(&self, items: Vec<Item>) -> Result<(), String>;
    /// Deletes many items.
    async fn batch_delete(&self, keys: Vec<(String, String)>) -> Result<(), String>;
    /// Gets many items (consistent); missing ones are left out.
    async fn batch_get(&self, keys: Vec<(String, String)>) -> Result<Vec<Item>, String>;
    /// Puts an item in the usage table.
    async fn put_usage(&self, item: Item) -> Result<(), String>;
}

/// The tables in memory (tests).
#[derive(Default)]
pub struct MemCatalog {
    /// `obs-index`.
    pub index: Mutex<BTreeMap<(String, String), Item>>,
    /// `obs-usage`, by (tenant, sk).
    pub usage: Mutex<BTreeMap<(String, String), Item>>,
}

impl MemCatalog {
    fn idx(&self) -> std::sync::MutexGuard<'_, BTreeMap<(String, String), Item>> {
        self.index
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[async_trait]
impl Catalog for MemCatalog {
    async fn get(&self, pk: &str, sk: &str) -> Result<Option<Item>, String> {
        Ok(self.idx().get(&(pk.to_owned(), sk.to_owned())).cloned())
    }

    async fn query(&self, pk: &str) -> Result<Vec<Item>, String> {
        Ok(self
            .idx()
            .iter()
            .filter(|((p, _), _)| p == pk)
            .map(|(_, v)| v.clone())
            .collect())
    }

    async fn put(&self, item: Item, cond: PutIf) -> Result<bool, String> {
        let key = key_of(&item);
        let mut idx = self.idx();
        let ok = match (cond, idx.get(&key)) {
            (PutIf::Always, _) | (_, None) => true,
            (PutIf::Absent, Some(_)) => false,
            (PutIf::AbsentOrExpired(now), Some(old)) => old
                .get("expires_at")
                .and_then(Attr::n)
                .is_some_and(|e| e < i128::from(now)),
        };
        if ok {
            idx.insert(key, item);
        }
        Ok(ok)
    }

    async fn add(&self, pk: &str, sk: &str, adds: Vec<(String, Attr)>) -> Result<(), String> {
        let mut idx = self.idx();
        let item = idx
            .entry((pk.to_owned(), sk.to_owned()))
            .or_insert_with(|| Item::from([("pk".to_owned(), s(pk)), ("sk".to_owned(), s(sk))]));
        for (name, value) in adds {
            match (item.get_mut(&name), value) {
                (Some(Attr::N(old)), Attr::N(add)) => {
                    let sum = old.parse::<i128>().unwrap_or(0) + add.parse::<i128>().unwrap_or(0);
                    *old = sum.to_string();
                }
                (Some(Attr::SS(old)), Attr::SS(add)) => old.extend(add),
                (_, v) => {
                    item.insert(name, v);
                }
            }
        }
        Ok(())
    }

    async fn set(&self, pk: &str, sk: &str, name: &str, value: Attr) -> Result<(), String> {
        let mut idx = self.idx();
        let item = idx
            .entry((pk.to_owned(), sk.to_owned()))
            .or_insert_with(|| Item::from([("pk".to_owned(), s(pk)), ("sk".to_owned(), s(sk))]));
        item.insert(name.to_owned(), value);
        Ok(())
    }

    async fn set_if(
        &self,
        pk: &str,
        sk: &str,
        sets: Vec<(String, Attr)>,
        when: (String, Attr),
    ) -> Result<bool, String> {
        let mut idx = self.idx();
        let Some(item) = idx.get_mut(&(pk.to_owned(), sk.to_owned())) else {
            return Ok(false);
        };
        if item.get(&when.0) != Some(&when.1) {
            return Ok(false);
        }
        item.extend(sets);
        Ok(true)
    }

    async fn delete(&self, pk: &str, sk: &str, owner: Option<&str>) -> Result<(), String> {
        let mut idx = self.idx();
        let key = (pk.to_owned(), sk.to_owned());
        if let Some(o) = owner
            && idx.get(&key).and_then(|i| i.get("owner")).and_then(Attr::s) != Some(o)
        {
            return Ok(());
        }
        idx.remove(&key);
        Ok(())
    }

    async fn batch_put(&self, items: Vec<Item>) -> Result<(), String> {
        let mut idx = self.idx();
        for it in items {
            idx.insert(key_of(&it), it);
        }
        Ok(())
    }

    async fn batch_delete(&self, keys: Vec<(String, String)>) -> Result<(), String> {
        let mut idx = self.idx();
        for k in keys {
            idx.remove(&k);
        }
        Ok(())
    }

    async fn batch_get(&self, keys: Vec<(String, String)>) -> Result<Vec<Item>, String> {
        let idx = self.idx();
        Ok(keys.iter().filter_map(|k| idx.get(k).cloned()).collect())
    }

    async fn put_usage(&self, item: Item) -> Result<(), String> {
        let t = item
            .get("tenant")
            .and_then(Attr::s)
            .unwrap_or_default()
            .to_owned();
        let sk = item.get("sk").and_then(Attr::s).unwrap_or_default().to_owned();
        self.usage
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert((t, sk), item);
        Ok(())
    }
}
