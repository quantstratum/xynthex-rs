// SPDX-License-Identifier: MIT

//! Simple Binary Encoding (SBE 1.0) codecs and async TLS clients for Xynthex
//! FIXP (`schemaId = 2748`), Market Data (`schemaId = 22617`, templates `1..=24`),
//! and Order Entry (`schemaId = 22617`, templates `100..=129`).

pub mod codec;
pub mod fixp;
pub mod md;
pub mod oe;
