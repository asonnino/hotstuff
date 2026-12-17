use crate::messages::RandomCoin;
use crate::config::Committee;
use crate::core::SeqNumber;
use crypto::PublicKey;
use std::collections::HashMap;

pub type LeaderElector = RandomLeaderElector;

pub struct RandomLeaderElector {
    committee: Committee,
    random_coins: HashMap<SeqNumber, RandomCoin>,
    fixed_leader: bool,
}

impl RandomLeaderElector {
    pub fn new(committee: Committee) -> Self {
        Self { committee, random_coins: HashMap::new(), fixed_leader: false }
    }

    pub fn with_fixed_leader(mut self, fixed_leader: bool) -> Self {
        self.fixed_leader = fixed_leader;
        self
    }

    pub fn get_leader(&self, round: SeqNumber) -> PublicKey {
        let mut keys: Vec<_> = self.committee.authorities.keys().cloned().collect();
        keys.sort();
        if self.fixed_leader {
            return keys[0];
        }
        keys[round as usize % self.committee.size()]
    }

    pub fn add_random_coin(&mut self, random_coin: RandomCoin) {
        self.random_coins.insert(random_coin.seq, random_coin);
    }

    pub fn get_fallback_leader(&self, view: SeqNumber) -> Option<PublicKey> {
        if !self.random_coins.contains_key(&view) {
            return None;
        }
        Some(self.random_coins.get(&view).unwrap().leader)
    }
}