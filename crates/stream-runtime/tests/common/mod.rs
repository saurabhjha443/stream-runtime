//! Shared test fixtures.

// Each test file compiles this module on its own and uses only part of it.
#![allow(dead_code)]

use stream_runtime::{Delivery, Event};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk(pub Vec<u8>);

impl Chunk {
    pub fn new(n: usize) -> Self {
        Self(vec![0u8; n])
    }
}

impl Event for Chunk {
    fn size(&self) -> usize {
        self.0.len()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress(pub u32);

impl Event for Progress {
    fn size(&self) -> usize {
        4
    }
    fn delivery(&self) -> Delivery {
        Delivery::Coalesce(1)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Heartbeat;

impl Event for Heartbeat {
    fn size(&self) -> usize {
        0
    }
    fn delivery(&self) -> Delivery {
        Delivery::FailFast
    }
}
