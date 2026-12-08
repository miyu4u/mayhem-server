use std::{
    io,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use mayhem_broker::{Broker, rpc::RpcRecovery};
use mayhem_core::storage::SeaOrmBrokerStore;
use tokio::time::{Instant, MissedTickBehavior, interval_at};

const DEADLINE_INTERVAL: Duration = Duration::from_secs(1);

pub(super) async fn restart(broker: &Broker<SeaOrmBrokerStore>) -> io::Result<()> {
    reconcile(broker, RpcRecovery::Restart).await
}

pub(super) async fn deadlines(broker: &Broker<SeaOrmBrokerStore>) -> io::Result<()> {
    let mut ticks = interval_at(Instant::now() + DEADLINE_INTERVAL, DEADLINE_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        reconcile(broker, RpcRecovery::Deadline).await?;
    }
}

async fn reconcile(broker: &Broker<SeaOrmBrokerStore>, mode: RpcRecovery) -> io::Result<()> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        .ok_or_else(|| io::Error::other("could not read the Core UTC clock"))?;
    broker.reconcile_rpc_records(mode, now).await.map_err(|_| {
        io::Error::other(match mode {
            RpcRecovery::Restart => "could not reconcile RPC records at Core startup",
            RpcRecovery::Deadline => "could not reconcile RPC deadlines",
        })
    })?;
    Ok(())
}
