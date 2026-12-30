// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

#![warn(clippy::clone_on_ref_ptr)]

mod test_cache_database_postgres;
mod test_cache_postgres;
mod test_cache_redis;
mod test_redis_queries;

#[cfg(all(feature = "defi", any(feature = "redis", feature = "postgres")))]
mod defi_currency;

#[cfg(all(target_os = "linux", any(feature = "redis", feature = "postgres")))]
mod order_list_restart;

#[cfg(all(target_os = "linux", any(feature = "redis", feature = "postgres")))]
mod position_archive_restart;

#[cfg(all(target_os = "linux", any(feature = "redis", feature = "postgres")))]
mod position_flip;

#[cfg(all(target_os = "linux", any(feature = "redis", feature = "postgres")))]
mod position_reopen;

/// Names the port of the Redis the Redis tests run against.
#[cfg(all(feature = "redis", any(target_os = "linux", feature = "defi")))]
const TEST_REDIS_PORT_VAR: &str = "NAUTILUS_TEST_REDIS_PORT";

/// Returns the port of the test Redis from [`TEST_REDIS_PORT_VAR`]. No test falls back to a
/// default port, so none reaches a server it was not pointed at.
///
/// # Panics
///
/// Panics when it is unset or not a port: each Redis test checks [`skip_without_test_redis`] first.
#[cfg(all(feature = "redis", any(target_os = "linux", feature = "defi")))]
fn test_redis_port() -> u16 {
    std::env::var(TEST_REDIS_PORT_VAR)
        .expect("the test Redis is named")
        .parse()
        .expect("the test Redis port is a number")
}

/// Returns `true`, after saying so, when no test Redis is named: the test then returns at once.
#[cfg(all(feature = "redis", any(target_os = "linux", feature = "defi")))]
fn skip_without_test_redis() -> bool {
    let skip = std::env::var_os(TEST_REDIS_PORT_VAR).is_none();
    if skip {
        eprintln!("skipped: {TEST_REDIS_PORT_VAR} is unset");
    }
    skip
}
