use futures::sink::unfold;
use futures::SinkExt;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;

fn create_mpsc_sink<T>(sender: mpsc::Sender<T>) -> impl futures::sink::Sink<T, Error=mpsc::error::SendError<T>>
where
    T: Send + 'static,
{
    unfold(sender, |sender, item: T| async move {
        sender.send(item).await?;
        Ok(sender)
    })
}

#[tokio::main]
async fn main() {
    let (tx, rx) = mpsc::channel(32);
    let sink = create_mpsc_sink(tx);
    futures::pin_mut!(sink);
    let mut stream = tokio_stream::wrappers::ReceiverStream::new(rx);

    sink.send("hello").await.unwrap();
    sink.send("world").await.unwrap();

    while let Some(item) = stream.next().await
    {
        println!("Received: {}", item);
    }
}