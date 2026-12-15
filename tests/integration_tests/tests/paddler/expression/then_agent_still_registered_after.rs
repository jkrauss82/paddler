use std::time::Duration;

use anyhow::Result;
use anyhow::anyhow;
use cucumber::then;
use tokio::time::sleep;

use crate::paddler_world::PaddlerWorld;

#[then(expr = "after {int} seconds agent {string} is still registered")]
pub async fn then_agent_still_registered_after(
    world: &mut PaddlerWorld,
    seconds: i64,
    agent_name: String,
) -> Result<()> {
    sleep(Duration::from_secs(seconds as u64)).await;

    let agents_response = world.balancer.management_client.fetch_agents().await?;

    if !agents_response
        .agents
        .iter()
        .any(|agent| agent.status.agent_name == agent_name)
    {
        return Err(anyhow!(
            "Agent '{}' was reaped after {} seconds, before the reaper's max peer age had elapsed",
            agent_name,
            seconds
        ));
    }

    Ok(())
}
