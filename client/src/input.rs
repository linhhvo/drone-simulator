use macroquad::{
    input::{get_char_pressed, is_key_pressed},
    prelude::{KeyCode, is_key_down},
};

use crate::chat_panel::ChatState;

/// Unit-length direction (or zero) from the arrow keys / WASD.
/// Screen coordinates: y grows downwards, so "up" is negative y.
pub fn input_direction() -> (f32, f32) {
    let dx = key_axis(&[KeyCode::Left], &[KeyCode::Right]);
    let dy = key_axis(&[KeyCode::Up], &[KeyCode::Down]);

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

/// press Enter focuses the input box, and press Enter again sends the chat content
/// press Esc to return to map.
pub fn poll_chat(chat: &mut ChatState, dt: f32) -> Option<String> {
    while let Some(c) = get_char_pressed() {
        chat.type_char(c);
    }
    chat.update_backspace(is_key_down(KeyCode::Backspace), dt);

    if is_key_pressed(KeyCode::Escape) {
        chat.blur();
    }
    if is_key_pressed(KeyCode::Enter) || is_key_pressed(KeyCode::KpEnter) {
        if chat.is_focused() {
            return chat.submit();
        }
        chat.focus();
    }
    None
}
