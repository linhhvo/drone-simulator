const MIN_MAP_SIZE: f32 = 100.0;
const MAX_MAP_SIZE: f32 = 1_000.0;

pub fn map_size_in_range(s: &str) -> Result<f32, String> {
    let v: f32 = s
        .parse()
        .map_err(|_| format!("`{s}` is not a valid number"))?;
    if (MIN_MAP_SIZE..=MAX_MAP_SIZE).contains(&v) {
        Ok(v)
    } else {
        Err(format!("must be between {MIN_MAP_SIZE} and {MAX_MAP_SIZE}"))
    }
}
