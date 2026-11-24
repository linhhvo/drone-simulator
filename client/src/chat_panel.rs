use std::collections::VecDeque;

use macroquad::{
    color::{Color, DARKGRAY, GOLD, GRAY, SKYBLUE, WHITE},
    math::Rect,
    shapes::{draw_line, draw_rectangle, draw_rectangle_lines},
    text::{draw_text, measure_text},
    time::get_time,
    window::screen_width,
};

pub const MAX_MESSAGES: usize = 200;
/// Longest chat line the user can type. Input is ASCII-only, so this is also a byte limit
/// and stays far below the protocol's 4096-byte message limit.
pub const MAX_INPUT_CHARS: usize = 200;
/// How long Backspace must be held before it starts repeating (seconds).
const BACKSPACE_REPEAT_DELAY: f32 = 0.4;
/// Time between repeated deletions while Backspace is held (seconds).
const BACKSPACE_REPEAT_INTERVAL: f32 = 0.04;

const PANEL_WIDTH_PX: f32 = 300.0;
/// The panel never takes more than this fraction of the window width.
const PANEL_MAX_FRACTION: f32 = 0.4;

const PADDING_PX: f32 = 8.0;
const TITLE_HEIGHT_PX: f32 = 30.0;
const INPUT_HEIGHT_PX: f32 = 34.0;
const FONT_SIZE: u16 = 16;
const LINE_HEIGHT_PX: f32 = 18.0;
const MESSAGE_GAP_PX: f32 = 4.0;

#[derive(Debug, Clone, PartialEq)]
pub struct ChatMessage {
    pub sender: String,
    pub content: String,
}

impl ChatMessage {
    /// Parse the payload of a server MSG: `<sender> <channel> <content>`.
    /// Returns `None` if a part is missing or the content is blank.
    pub fn parse(payload: &str) -> Option<ChatMessage> {
        let mut parts = payload.splitn(3, ' ');
        let sender = parts.next().filter(|s| !s.is_empty())?;
        let _channel = parts.next()?;
        let content = parts.next()?.trim();
        if content.is_empty() {
            return None;
        }
        Some(ChatMessage {
            sender: sender.to_string(),
            content: content.to_string(),
        })
    }
}

#[derive(Default)]
pub struct ChatState {
    pub messages: VecDeque<ChatMessage>,
    input: String,
    focused: bool,
    backspace_held: f32,
}

impl ChatState {
    pub fn push(&mut self, message: ChatMessage) {
        self.messages.push_back(message);
        while self.messages.len() > MAX_MESSAGES {
            self.messages.pop_front();
        }
    }

    pub fn input(&self) -> &str {
        &self.input
    }

    /// While focused, the keyboard types into the chat and the drone does not move.
    pub fn is_focused(&self) -> bool {
        self.focused
    }

    pub fn focus(&mut self) {
        self.focused = true;
    }

    /// Leave the input box but keep the unsent draft.
    pub fn blur(&mut self) {
        self.focused = false;
        self.backspace_held = 0.0;
    }

    /// Append a typed character. Ignored when not focused, for control characters, for
    /// non-ASCII characters (the built-in font cannot draw them) and when the line is full.
    pub fn type_char(&mut self, c: char) {
        if self.focused && c.is_ascii() && !c.is_control() && self.input.len() < MAX_INPUT_CHARS {
            self.input.push(c);
        }
    }

    /// Call once per frame with whether Backspace is held: deletes one character when the key
    /// goes down, then repeats after a short delay.
    pub fn update_backspace(&mut self, held: bool, dt: f32) {
        if !held || !self.focused {
            self.backspace_held = 0.0;
            return;
        }
        let first = self.backspace_held == 0.0;
        self.backspace_held += dt.max(f32::EPSILON);
        if first {
            self.input.pop();
        } else if self.backspace_held >= BACKSPACE_REPEAT_DELAY {
            self.input.pop();
            self.backspace_held -= BACKSPACE_REPEAT_INTERVAL;
        }
    }

    /// Finish the current line: leaves focus and returns the trimmed text to send,
    /// or `None` if the line was blank.
    pub fn submit(&mut self) -> Option<String> {
        self.blur();
        let text = self.input.trim().to_string();
        self.input.clear();
        (!text.is_empty()).then_some(text)
    }
}

/// Width of the chat panel for the current window size.
pub fn panel_width() -> f32 {
    PANEL_WIDTH_PX.min(screen_width() * PANEL_MAX_FRACTION)
}

/// Draw the whole panel (title, message history and input line) inside `area`.
pub fn draw_panel(chat: &ChatState, own_name: &str, area: Rect) {
    draw_rectangle(
        area.x,
        area.y,
        area.w,
        area.h,
        Color::new(0.0, 0.0, 0.0, 0.55),
    );
    let border = if chat.is_focused() { GOLD } else { DARKGRAY };
    draw_rectangle_lines(area.x, area.y, area.w, area.h, 2.0, border);

    let text_x = area.x + PADDING_PX;
    let text_w = area.w - 2.0 * PADDING_PX;

    draw_text("Chat", text_x, area.y + 21.0, 20.0, GOLD);

    let input_top = area.y + area.h - INPUT_HEIGHT_PX;
    draw_line(area.x, input_top, area.x + area.w, input_top, 1.0, DARKGRAY);
    draw_input(chat, text_x, input_top, text_w);

    draw_messages(
        chat,
        own_name,
        text_x,
        text_w,
        area.y + TITLE_HEIGHT_PX,
        input_top - PADDING_PX / 2.0,
    );
}

/// Draw the input line. When it is longer than the box only its end is shown.
fn draw_input(chat: &ChatState, x: f32, top: f32, width: f32) {
    let baseline = top + INPUT_HEIGHT_PX * 0.65;

    if chat.is_focused() {
        // Blinking cursor, twice a second.
        let cursor = if (get_time() * 2.0) as u64 % 2 == 0 {
            "_"
        } else {
            " "
        };
        let line = format!("{}{}", chat.input(), cursor);
        draw_text(
            tail_that_fits(&line, width),
            x,
            baseline,
            FONT_SIZE as f32,
            WHITE,
        );
    } else if chat.input().is_empty() {
        draw_text("Press Enter to chat", x, baseline, FONT_SIZE as f32, GRAY);
    } else {
        // An unsent draft is kept while the box is not focused.
        draw_text(
            tail_that_fits(chat.input(), width),
            x,
            baseline,
            FONT_SIZE as f32,
            GRAY,
        );
    }
}

/// Draw the history from the bottom up, newest message lowest, until the area is full.
fn draw_messages(chat: &ChatState, own_name: &str, x: f32, width: f32, top: f32, bottom: f32) {
    let mut y = bottom; // bottom edge of the next line to draw

    'history: for message in chat.messages.iter().rev() {
        let colour = sender_colour(message, own_name);
        for line in wrap_text(&display_text(message), width).iter().rev() {
            if y - LINE_HEIGHT_PX < top {
                break 'history;
            }
            draw_text(line, x, y - 4.0, FONT_SIZE as f32, colour);
            y -= LINE_HEIGHT_PX;
        }
        y -= MESSAGE_GAP_PX;
    }
}

fn sender_colour(message: &ChatMessage, own_name: &str) -> Color {
    if message.sender == own_name {
        SKYBLUE
    } else {
        WHITE
    }
}

/// `sender: content`, with anything the built-in font cannot draw replaced by `?`.
fn display_text(message: &ChatMessage) -> String {
    format!("{}: {}", message.sender, message.content)
        .chars()
        .map(|c| {
            if c.is_ascii() && !c.is_control() {
                c
            } else {
                '?'
            }
        })
        .collect()
}

fn text_width(text: &str) -> f32 {
    measure_text(text, None, FONT_SIZE, 1.0).width
}

/// The longest end part of `text` that fits in `max_width` pixels.
fn tail_that_fits(text: &str, max_width: f32) -> &str {
    let mut start = 0;
    while start < text.len() && text_width(&text[start..]) > max_width {
        start += text[start..].chars().next().map_or(1, char::len_utf8);
    }
    &text[start..]
}

/// Break `text` into lines no wider than `max_width` pixels. Lines break at spaces;
/// a single word wider than the panel is split between characters.
fn wrap_text(text: &str, max_width: f32) -> Vec<String> {
    let mut lines = Vec::new();
    let mut current = String::new();

    for word in text.split_whitespace() {
        let candidate = if current.is_empty() {
            word.to_string()
        } else {
            format!("{current} {word}")
        };
        if text_width(&candidate) <= max_width {
            current = candidate;
            continue;
        }

        if !current.is_empty() {
            lines.push(std::mem::take(&mut current));
        }

        // The word starts a new line; split it if it is too wide even on its own.
        let mut piece = String::new();
        for ch in word.chars() {
            piece.push(ch);
            if piece.chars().count() > 1 && text_width(&piece) > max_width {
                piece.pop();
                lines.push(std::mem::take(&mut piece));
                piece.push(ch);
            }
        }
        current = piece;
    }

    if !current.is_empty() {
        lines.push(current);
    }
    lines
}
