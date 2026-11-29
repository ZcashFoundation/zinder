use super::*;

#[tokio::test]
async fn range_deadline_bounds_an_idle_peer() -> Result<(), Box<dyn std::error::Error>> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint =
        tonic::transport::Endpoint::from_shared(format!("http://{}", listener.local_addr()?))?;
    let interceptor = zinder_runtime::BearerTokenClientInterceptor::new(None)?;
    let mut grpc = Grpc::new(AuthenticatedChannel::new(
        endpoint.connect_lazy(),
        interceptor,
    ));
    let result = read_frames(
        &mut grpc,
        (1, 2),
        Duration::from_millis(20),
        2,
        Instant::now(),
    )
    .await;
    let Err(error) = result else {
        return Err("range from an idle peer should time out".into());
    };
    assert!(error.to_string().contains("exceeded its 20ms deadline"));
    Ok(())
}
