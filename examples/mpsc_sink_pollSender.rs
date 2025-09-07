use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;
use tokio_util::sync::PollSender;

#[tokio::main]
async fn main() {
    // 创建 MPSC 通道
    let (tx, rx) = mpsc::channel(32);

    // 将普通 sender转化为 PollSender
    let sink = PollSender::new(tx);

    // 包装接收端为 Stream (使用 tokio-stream 的 ReceiverStream)
    let mut stream = ReceiverStream::new(rx);

    // 现在可以使用 Sink 和 Stream 的各种组合器了
    // 例如使用 futures::SinkExt 和 futures::StreamExt 的扩展方法

    // 发送一些数据
    let mut sink = sink;
    futures::SinkExt::send(&mut sink, "Hello").await.unwrap();
    futures::SinkExt::send(&mut sink, "World").await.unwrap();

    // 接收数据
    while let Some(item) = stream.next().await {
        println!("Received: {}", item);
    }
}