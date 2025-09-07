use futures::Sink;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;

// 为 mpsc::Sender 实现 Sink trait
pub struct MpscSink<T> {
    sender: mpsc::Sender<T>,
}

impl<T> MpscSink<T> {
    pub fn new(sender: mpsc::Sender<T>) -> Self {
        Self { sender }
    }
}

impl<T> Sink<T> for MpscSink<T>
where
    T: Send + 'static,
{
    type Error = mpsc::error::SendError<T>;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // 检查通道容量，如果有容量就返回 Ready
        if self.sender.capacity() > 0 {
            Poll::Ready(Ok(()))
        } else {
            // 通道满，需要等待
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }

    fn start_send(self: Pin<&mut Self>, item: T) -> Result<(), Self::Error> {
        // 使用 try_send，但需要将 TrySendError 转换为 SendError
        self.sender.try_send(item).map_err(|e| {
            match e {
                mpsc::error::TrySendError::Full(item) => {
                    // 通道满的情况应该已经在 poll_ready 中处理了
                    // 如果这里出现，说明有逻辑错误
                    mpsc::error::SendError(item)
                }
                mpsc::error::TrySendError::Closed(item) => {
                    // 通道已关闭
                    mpsc::error::SendError(item)
                }
            }
        })
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // mpsc 通道不需要显式刷新，消息发送后立即可用
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // 关闭发送端 - 实际上就是丢弃它
        // mpsc::Sender 在丢弃时会自动关闭通道
        Poll::Ready(Ok(()))
    }
}

#[tokio::main]
async fn main() {
    // 创建 MPSC 通道
    let (tx, rx) = mpsc::channel(32);

    // 包装发送端为 Sink
    let sink = MpscSink::new(tx);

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
