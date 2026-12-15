use std::process::Stdio;

use anyhow::Result;
use anyhow::anyhow;
use cucumber::when;
use tokio::process::Command;

use crate::paddler_world::PaddlerWorld;

#[when(expr = "agent {string} stops reporting")]
pub async fn when_agent_stops_reporting(
    world: &mut PaddlerWorld,
    agent_name: String,
) -> Result<()> {
    let pid = world
        .agents
        .instances
        .get(&agent_name)
        .and_then(|child| child.id())
        .ok_or_else(|| anyhow!("Agent {} is not running", agent_name))?;

    // SIGSTOP freezes the agent while leaving its sockets open. Killing it would
    // make the balancer notice through the closed connection (RemovePeerGuard)
    // instead, so a stuck-but-connected peer - what the reaper has to catch -
    // would never be observed.
    let status = Command::new("/bin/kill")
        .arg("-STOP")
        .arg(pid.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await?;

    if !status.success() {
        return Err(anyhow!("Failed to stop agent {}: {}", agent_name, status));
    }

    Ok(())
}
