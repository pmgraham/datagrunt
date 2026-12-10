//! Pure-Rust port of datagrunt's csvcomponents logic. No PyO3 here.
#![forbid(unsafe_code)]

pub mod delimiter;
pub mod dialect;
pub mod io;
pub mod normalize;
pub mod ragged;
pub mod rows;
