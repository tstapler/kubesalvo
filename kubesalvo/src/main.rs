//! kubesalvo: whole Karavel clusters in one process, from a seed.
//! Run without arguments for what it can do.

mod check;
mod cluster;
mod exec;
mod fakeapi;
mod http;
mod kinds;
mod lab;
mod node;
mod pg;
mod plan;
mod tool;

fn main() {
    tool::main()
}
