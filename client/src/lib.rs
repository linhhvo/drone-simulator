pub mod connection;
pub mod flight;
pub mod network;
pub mod udp;

pub fn username_width<'a>(names: impl Iterator<Item = &'a str>) -> usize {
    names
        .map(|s| s.chars().count())
        .fold("USERNAME".len(), usize::max)
}
