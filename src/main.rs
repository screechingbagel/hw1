use std::env;

use iroh::{Endpoint, EndpointId, endpoint::presets, protocol::Router};
use iroh_gossip::{Gossip, TopicId, api::Event};
use iroh_tickets::{Ticket, endpoint::EndpointTicket};
use n0_error::{Result, StdResultExt};
use n0_future::StreamExt;

#[tokio::main]
async fn main() -> Result<()> {
    // create an iroh endpoint that includes the standard address lookup mechanisms
    // we've built at number0
    let endpoint = Endpoint::bind(presets::N0).await?;

    // build gossip protocol
    let gossip = Gossip::builder().spawn(endpoint.clone());

    use iroh_tickets::endpoint::EndpointTicket;
    let ticket = EndpointTicket::new(endpoint.addr());
    println!(
        "Share this ticket to let others join the gossip topic: {}",
        ticket.encode_string()
    );

    // setup router
    let router = Router::builder(endpoint)
        .accept(iroh_gossip::ALPN, gossip.clone())
        .spawn();

    // gossip swarms are centered around a shared "topic id", which is a 32 byte identifier
    // let topic_id = TopicId::from_bytes([23u8; 32]);
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update("VeryMerryTerryBerry!".as_bytes());
    let topic_id_bytes = hasher.finalize();
    let topic_id = TopicId::from_bytes(topic_id_bytes.into());

    // and you need some bootstrap peers to join the swarm
    let args: Vec<String> = env::args().collect();
    let bootstrap_peers = bootstrap_peers(&args[1..]);

    // then, you can subscribe to the topic and join your initial peers
    let (sender, mut receiver) = gossip.subscribe(topic_id, bootstrap_peers).await?.split();

    // you might want to wait until you joined at least one other peer:
    receiver.joined().await?;

    // then, you can broadcast messages to all other peers!
    sender
        .broadcast(b"hello world this is a gossip message".to_vec().into())
        .await?;

    // and read messages from others
    while let Some(event) = receiver.next().await {
        if let Event::Received(message) = event? {
            println!(
                "received a message: {:?}",
                std::str::from_utf8(&message.content)
            );
        }
    }

    // clean shutdown makes sure that other peers are notified that you went offline
    router.shutdown().await.std_context("shutdown router")?;
    Ok(())
}

fn bootstrap_peers(given: &[String]) -> Vec<EndpointId> {
    // insert your bootstrap peers here, or get them from your environment
    let decodeds: Vec<EndpointId> = given
        .iter()
        .map(|ticket| ticket.parse::<EndpointTicket>().unwrap().endpoint_addr().id)
        .collect();
    decodeds
}
