//! Runs the historical h2 client cases against the loopback compatibility fixture.

mod stream;

use eyre::{OptionExt as _, Result, WrapErr as _, ensure};
use stream::{RangeCase, check_range};
use tonic::codec::CompressionEncoding;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let address = std::env::args()
        .nth(1)
        .ok_or_eyre("missing fixture address")?
        .parse::<std::net::SocketAddr>()?;
    ensure!(address.ip().is_loopback(), "expected a loopback fixture");
    for encoding in [None, Some(CompressionEncoding::Gzip)] {
        let report = check_range(
            address,
            &mut h2::client::Builder::new(),
            RangeCase {
                encoding,
                transparent: false,
                descending: false,
            },
        )
        .await
        .wrap_err_with(|| format!("h2 compatibility case {encoding:?}"))?;
        println!("{report}");
    }
    Ok(())
}
