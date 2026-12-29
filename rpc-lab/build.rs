use prost_build::{Service, ServiceGenerator};
use std::fmt::Write;

#[derive(Debug)]
struct Nats;

impl ServiceGenerator for Nats {
    fn generate(&mut self, service: Service, buf: &mut String) {
        let name = service.name;
        let mut methods = String::new();
        let mut routes = String::new();
        writeln!(buf, "pub trait {name} {{").unwrap();
        for m in service.methods {
            assert!(!m.client_streaming && !m.server_streaming, "unary only");
            let (f, i, o) = (m.name, m.input_type, m.output_type);
            let subject = format!(
                "{}.{}.{}",
                service.package, service.proto_name, m.proto_name
            );
            writeln!(buf, "fn {f}(&mut self, req: {i}) -> Rpc<{o}>;").unwrap();
            writeln!(
                methods,
                r#"
                pub async fn {f}(&self, req: {i}) -> Rpc<{o}> {{
                    call(&self.0, "{subject}", req).await
                }}"#
            )
            .unwrap();
            writeln!(
                routes,
                r#"
                register(&mut streams, nc, "{subject}", S::{f}).await?;"#
            )
            .unwrap();
        }
        writeln!(buf, "}}").unwrap();
        writeln!(
            buf,
            "
            pub struct {name}Client(pub async_nats::Client);
            impl {name}Client {{ {methods} }}
            pub async fn serve<S: {name} + 'static>(
                nc: &async_nats::Client, state: S
            ) -> Result<(), async_nats::Error> {{
                let mut streams = Streams::new();
                {routes}
                listen(nc, state, streams).await
            }}"
        )
        .unwrap();
    }
}

fn main() {
    let variant = if cfg!(feature = "next") {
        "next"
    } else {
        "base"
    };
    let path = format!("gen/{variant}.bin");
    println!("cargo:rerun-if-changed={path}");
    let mut config = prost_build::Config::new();
    if !cfg!(feature = "manual") {
        config.service_generator(Box::new(Nats));
    }
    config
        .file_descriptor_set_path(path)
        .skip_protoc_run()
        .compile_protos(&["operations.proto"], &["."])
        .expect("run generate.ps1 before cargo build");
}
