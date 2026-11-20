use macroquad::prelude::{KeyCode, is_key_down};

/// Unit-length direction (or zero) from the arrow keys / WASD.
/// Screen coordinates: y grows downwards, so "up" is negative y.
pub fn input_direction() -> (f32, f32) {
    let dx = key_axis(&[KeyCode::Left, KeyCode::A], &[KeyCode::Right, KeyCode::D]);
    let dy = key_axis(&[KeyCode::Up, KeyCode::W], &[KeyCode::Down, KeyCode::S]);

    let len = dx.hypot(dy);
    if len > 0.0 {
        (dx / len, dy / len)
    } else {
        (0.0, 0.0)
    }
}

/// -1, 0 or 1 depending on which of the two key groups is held down.
fn key_axis(negative: &[KeyCode], positive: &[KeyCode]) -> f32 {
    let held = |keys: &[KeyCode]| keys.iter().any(|&k| is_key_down(k));
    (held(positive) as i32 - held(negative) as i32) as f32
}
