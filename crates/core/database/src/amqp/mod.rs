#[allow(clippy::module_inception)]
pub mod amqp;

pub(crate) use amqp::try_get_amqp;
pub use amqp::{AMQP, get_amqp};
