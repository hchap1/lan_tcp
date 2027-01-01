//! Regression check for a server started before the host has a network address.
//!
//! Run in a network namespace holding nothing but loopback:
//!
//!     sudo unshare -n ./target/debug/examples/server_without_network
//!
//! Before the fix this printed FAIL immediately: `spawn_server` returned `Ok`
//! while the task behind it had already given up and closed the listening
//! socket. It should now wait instead.

use std::time::Duration;

fn main() {
    let runtime = tokio::runtime::Runtime::new().unwrap();

    runtime.block_on(async {
        println!("calling spawn_server with no non-loopback address available");

        tokio::select! {
            result = lan_tcp::networking::node::Node::spawn_server("EXAMPLE", 12399, 8) => {
                println!("FAIL: spawn_server returned ok={} despite no network", result.is_ok());
            }
            _ = tokio::time::sleep(Duration::from_secs(6)) => {
                println!("PASS: spawn_server is still waiting for an address");
            }
        }
    });
}
