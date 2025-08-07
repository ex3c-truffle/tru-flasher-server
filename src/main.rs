mod tooling;
use tonic::transport::Server;
use crate::tooling::{tru_service::TruService, tru_service::tru::tru_server::TruServer};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "127.0.0.1:8080".parse()?;
    let tru_service = TruService::new().await?;

    println!("TRU service starting on {}", addr);
    
    Server::builder()
        .add_service(TruServer::new(tru_service))
        .serve(addr)
        .await?;

    Ok(())
}