use actix_web::web::Data;
use actix_web::{web, App, HttpRequest, HttpServer, Responder};
use actix_ws::Message;
use futures_util::StreamExt;
use tokio::sync::broadcast::Sender;

#[actix_web::main]
async fn main() {
    let (tx, _) = tokio::sync::broadcast::channel::<String>(100);
    HttpServer::new(move || {
        App::new()
            .app_data(Data::new(tx.clone()))
            .route("/ws", web::get().to(ws))
    })
        .bind("0.0.0.0:8080")
        .unwrap()
        .run()
        .await
        .unwrap()
}

async fn ws(req: HttpRequest, body: web::Payload, tx: web::Data<Sender<String>>) -> impl Responder {
    let (res, mut session, mut stream) = actix_ws::handle(&req, body).unwrap();

    let mut rx = tx.subscribe();

    actix_web::rt::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            session.text(msg).await.unwrap();
        }
    });

    actix_web::rt::spawn(async move {
        while let Some(Ok(msg)) = stream.next().await {
            match msg {
                Message::Text(content) => {
                    tx.send(content.to_string()).unwrap();
                }
                _ => (),
            }
        }
    });

    res
}
