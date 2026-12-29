//! Allocate one directory for each tenant's isolated authority namespace.
//! A hint can be stale. The receiver must fence every commit.
use atto_fencing::authority::{self, Phase, Record};
use atto_object_store::ObjectStore;
use std::collections::BTreeMap;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Route {
    pub actor: String,
    pub owner: String,
    pub epoch: u64,
    pub revision: u64,
    pub active: bool,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Invalid,
    Full,
    Stale,
    Conflict,
    Authority(authority::Error),
}
pub struct Directory {
    limit: usize,
    entries: BTreeMap<String, Route>,
}
impl Directory {
    pub fn new(limit: usize) -> Result<Self, Error> {
        if !(1..=65536).contains(&limit) {
            return Err(Error::Invalid);
        }
        Ok(Self {
            limit,
            entries: BTreeMap::new(),
        })
    }
    pub fn hint(&self, actor: &str) -> Option<&Route> {
        self.entries.get(actor)
    }
    pub fn refresh(&mut self, store: &impl ObjectStore, actor: &str) -> Result<Route, Error> {
        let record = authority::read(store, actor).map_err(Error::Authority)?;
        self.observe(&record)
    }
    /// Accept only records from a trusted source. Retain the epoch on hibernation.
    pub fn observe(&mut self, r: &Record) -> Result<Route, Error> {
        if r.epoch == 0
            || r.actor.is_empty()
            || r.owner.is_empty()
            || r.actor.len() > 128
            || r.owner.len() > 128
        {
            return Err(Error::Invalid);
        }
        let active = r.phase == Phase::Active;
        if let Some(old) = self.entries.get(&r.actor) {
            if r.epoch < old.epoch || r.revision < old.revision {
                return Err(Error::Stale);
            }
            if r.epoch == old.epoch {
                if r.owner != old.owner {
                    return Err(Error::Conflict);
                }
                if !old.active && active {
                    return Err(Error::Stale);
                }
            }
        } else if self.entries.len() == self.limit {
            return Err(Error::Full);
        }
        let route = Route {
            actor: r.actor.clone(),
            owner: r.owner.clone(),
            epoch: r.epoch,
            revision: r.revision,
            active,
        };
        self.entries.insert(r.actor.clone(), route.clone());
        Ok(route)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use atto_object_store::MemoryStore;
    #[test]
    fn delayed_updates_never_revive_an_old_owner() {
        let mut s = MemoryStore::default();
        let mut d = Directory::new(1).unwrap();
        let a = authority::create(&mut s, "x", "a", vec![]).unwrap();
        d.refresh(&s, "x").unwrap();
        let b = authority::transfer(&mut s, "x", &a.guard(), "b").unwrap();
        assert_eq!(d.refresh(&s, "x").unwrap().owner, "b");
        assert_eq!(d.observe(&a), Err(Error::Stale));
        let h = authority::hibernate(&mut s, "x", &b.guard()).unwrap();
        assert!(!d.refresh(&s, "x").unwrap().active);
        assert_eq!(d.observe(&b), Err(Error::Stale));
        authority::reactivate(&mut s, "x", &h.guard(), "c").unwrap();
        assert_eq!(d.refresh(&s, "x").unwrap().epoch, 3);
        let other = authority::create(&mut s, "y", "b", vec![]).unwrap();
        assert_eq!(d.observe(&other), Err(Error::Full));
    }
}
