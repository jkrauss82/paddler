use std::time::Duration;

use anyhow::Result;
use anyhow::anyhow;
use cucumber::then;
use tokio::time::sleep;

use crate::paddler_world::PaddlerWorld;

const POLL_INTERVAL: Duration = Duration::from_millis(500);
const MAX_WAIT: Duration = Duration::from_secs(45);

#[then(expr = "eventually agent {string} is gone from the balancer")]
pub async fn then_eventually_agent_is_gone(
    world: &mut PaddlerWorld,
    agent_name: String,
) -> Result<()> {
    let mut elapsed = Duration::ZERO;

    while elapsed < MAX_WAIT {
        let agents_response = world.balancer.management_client.fetch_agents().await?;

        if !agents_response
            .agents
            .iter()
            .any(|agent| agent.status.agent_name == agent_name)
        {
            return Ok(());
        }

        sleep(POLL_INTERVAL).await;
        elapsed += POLL_INTERVAL;
    }

    Err(anyhow!(
        "Agent '{}' was still registered after {} seconds and was never reaped",
        agent_name,
        MAX_WAIT.as_secs()
    ))
}
