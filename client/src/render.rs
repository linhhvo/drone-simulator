use std::f32::consts::FRAC_PI_2;

use common::logic::{DroneStatus, FINISH_THRESHOLD, OBSTACLE_RADIUS};
use macroquad::{
    color::{DARKGRAY, GOLD, MAROON},
    prelude::{
        BLACK, BLUE, Color, DrawTextureParams, GRAY, Rect, SKYBLUE, Texture2D, VIOLET, WHITE,
        YELLOW, draw_circle, draw_circle_lines, draw_rectangle, draw_rectangle_lines, draw_text,
        draw_texture_ex, load_texture, screen_height, screen_width, vec2,
    },
};
use tracing::warn;

use crate::{
    chat_panel::{self, panel_width},
    world::{DRONE_RADIUS, DroneState, World},
};

const BACKGROUND_TILE_PATHS: [&str; 3] = [
    "assets/tile-moss-1.png",
    "assets/tile-moss-2.png",
    "assets/tile-moss-3.png",
];
const DRONE_TEXTURE_PATH: &str = "assets/drone.png";
const OBSTACLE_TEXTURE_PATH: &str = "assets/mushroom.png";
const FINISH_TEXTURE_PATH: &str = "assets/flag.png";

/// Size of one background tile, in map units.
const TILE_UNITS: f32 = 10.0;
/// Drawn size of the drone sprite and the finish marker, in map units
const DRONE_SPRITE_UNITS: f32 = 6.0;
const FINISH_SPRITE_UNITS: f32 = 5.0;
/// Sprites never get smaller than this on screen, however far the map is zoomed out.
const MIN_SPRITE_PX: f32 = 24.0;

const MARGIN_PX: f32 = 20.0;
const HUD_HEIGHT_PX: f32 = 48.0;
// Sizes used when a texture is missing and a plain shape is drawn instead.
const MIN_DRONE_PX: f32 = 4.0;
const MIN_FINISH_PX: f32 = 6.0;
/// Every drone gets the colour at index `drone_id % len`, so drones can be told apart.
const DRONE_PALETTE: [Color; 7] = [WHITE, SKYBLUE, VIOLET, MAROON, GRAY, YELLOW, BLUE];
const SPRITE_FACING: f32 = FRAC_PI_2;

/// Textures loaded once at startup. Any of them may be missing; the matching
/// element is then drawn as a plain shape or colour.
pub struct Assets {
    background_tiles: Vec<Texture2D>,
    drone: Option<Texture2D>,
    obstacle: Option<Texture2D>,
    finish: Option<Texture2D>,
}

impl Assets {
    pub async fn load() -> Assets {
        let mut background_tiles = Vec::new();
        for path in BACKGROUND_TILE_PATHS {
            background_tiles.extend(load_optional(path).await);
        }
        Assets {
            background_tiles,
            drone: load_optional(DRONE_TEXTURE_PATH).await,
            obstacle: load_optional(OBSTACLE_TEXTURE_PATH).await,
            finish: load_optional(FINISH_TEXTURE_PATH).await,
        }
    }
}

async fn load_optional(path: &str) -> Option<Texture2D> {
    match load_texture(path).await {
        Ok(texture) => Some(texture),
        Err(e) => {
            warn!("cannot load texture {path}, using a plain shape instead: {e}");
            None
        }
    }
}

/// Mapping from map coordinates to screen pixels.
struct Viewport {
    scale: f32,
    origin_x: f32,
    origin_y: f32,
}

impl Viewport {
    /// Fit the whole map into the window below the HUD, keeping the aspect ratio.
    fn fit(world: &World) -> Option<Viewport> {
        if !world.has_map() {
            return None;
        }
        let avail_w = screen_width() - MARGIN_PX - panel_width() - 2.0 * MARGIN_PX;
        let avail_h = screen_height() - HUD_HEIGHT_PX - MARGIN_PX;
        if avail_w <= 0.0 || avail_h <= 0.0 {
            return None;
        }

        let scale = (avail_w / world.map_w).min(avail_h / world.map_h);
        Some(Viewport {
            scale,
            origin_x: MARGIN_PX + (avail_w - world.map_w * scale) / 2.0,
            origin_y: HUD_HEIGHT_PX + (avail_h - world.map_h * scale) / 2.0,
        })
    }

    fn to_screen(&self, x: f32, y: f32) -> (f32, f32) {
        (
            self.origin_x + x * self.scale,
            self.origin_y + y * self.scale,
        )
    }
}

/// Draw one frame of the whole world.
pub fn draw(world: &World, assets: &Assets, username: String) {
    draw_hud(world);
    let Some(view) = Viewport::fit(world) else {
        return;
    };

    chat_panel::draw_panel(&world.chat, &username, chat_rect(&view, world));

    draw_map(world, &view, assets);
    draw_obstacles(world, &view, assets);
    draw_own_task(world, &view, assets);

    // Other drones first, so the player's own drone is drawn on top.
    for (&id, drone) in &world.drones {
        if Some(id) != world.drone_id {
            draw_drone(&view, assets, id, username.clone(), drone, false);
        }
    }
    if let Some(id) = world.drone_id
        && let Some(drone) = world.drones.get(&id)
    {
        draw_drone(&view, assets, id, username.clone(), drone, true);
    }
}

fn draw_hud(world: &World) {
    let own_line = match world.drone_id {
        None => "connecting...".to_string(),
        Some(id) => {
            let state = match world.drones.get(&id) {
                Some(d) if d.current_task.is_some() => d.status.to_string(),
                Some(d) => format!("{} (no active task)", d.status),
                None => "waiting for a task".to_string(),
            };
            let hint = if world.chat.is_focused() {
                "chat: Enter to send, Esc to leave"
            } else {
                "arrow keys to fly, Enter to chat"
            };
            format!("Drone #{id}: {state}   |   {hint}")
        }
    };

    draw_text(&own_line, MARGIN_PX, 20.0, 22.0, GOLD);
    draw_text(&world.status_line, MARGIN_PX, 42.0, 20.0, YELLOW);
}

fn draw_map(world: &World, view: &Viewport, assets: &Assets) {
    let (w, h) = (world.map_w * view.scale, world.map_h * view.scale);
    draw_background(world, view, assets);
    draw_rectangle_lines(view.origin_x, view.origin_y, w, h, 2.0, DARKGRAY);
}

fn draw_background(world: &World, view: &Viewport, assets: &Assets) {
    let (w, h) = (world.map_w * view.scale, world.map_h * view.scale);
    if assets.background_tiles.is_empty() {
        draw_rectangle(view.origin_x, view.origin_y, w, h, GRAY);
        return;
    }

    // The grid is counted in map units, so it does not change when the window is resized.
    let cols = (world.map_w / TILE_UNITS).ceil() as u32;
    let rows = (world.map_h / TILE_UNITS).ceil() as u32;
    let tile = TILE_UNITS * view.scale; // tile size in pixels

    for row in 0..rows {
        for col in 0..cols {
            // Neighbouring tiles share the same edge value, so there are no hairline gaps.
            // The last column and row are cropped at the map edge.
            let (x0, x1) = (col as f32 * tile, ((col + 1) as f32 * tile).min(w));
            let (y0, y1) = (row as f32 * tile, ((row + 1) as f32 * tile).min(h));

            let index = tile_index(col, row, assets.background_tiles.len());
            let texture = &assets.background_tiles[index];
            draw_texture_ex(
                texture,
                view.origin_x + x0,
                view.origin_y + y0,
                WHITE,
                DrawTextureParams {
                    dest_size: Some(vec2(x1 - x0, y1 - y0)),
                    // Only the visible part of an edge tile is sampled, so it is cropped, not squashed.
                    source: Some(Rect::new(
                        0.0,
                        0.0,
                        texture.width() * (x1 - x0) / tile,
                        texture.height() * (y1 - y0) / tile,
                    )),
                    ..Default::default()
                },
            );
        }
    }
}

/// Which tile to use for a grid cell. A cheap integer hash gives a random-looking pattern
/// that is the same on every frame and on every client.
fn tile_index(col: u32, row: u32, count: usize) -> usize {
    let mut h = col.wrapping_mul(0x9E37_79B1) ^ row.wrapping_mul(0x85EB_CA6B);
    h ^= h >> 15;
    h = h.wrapping_mul(0x2C1B_3C6D);
    h ^= h >> 13;
    h as usize % count
}

fn draw_obstacles(world: &World, view: &Viewport, assets: &Assets) {
    for &(x, y) in &world.obstacles {
        let (sx, sy) = view.to_screen(x, y);
        let diameter = 2.0 * OBSTACLE_RADIUS * view.scale;
        match &assets.obstacle {
            Some(texture) => draw_sprite(texture, sx, sy, diameter, WHITE, 0.0),
            None => draw_circle(sx, sy, diameter / 2.0, MAROON),
        }
    }
}

/// Mark the finish of the player's current task and a guide line towards it.
fn draw_own_task(world: &World, view: &Viewport, assets: &Assets) {
    let Some(id) = world.drone_id else { return };
    let Some(drone) = world.drones.get(&id) else {
        return;
    };
    let Some(task) = drone.current_task else {
        return;
    };

    let (fx, fy) = view.to_screen(task.fin_x, task.fin_y);

    match &assets.finish {
        Some(texture) => {
            let size = (FINISH_SPRITE_UNITS * view.scale).max(MIN_SPRITE_PX);
            draw_sprite(texture, fx, fy, size, WHITE, 0.0);
        }
        None => {
            let radius = (FINISH_THRESHOLD * view.scale).max(MIN_FINISH_PX);
            draw_circle_lines(fx, fy, radius, 2.0, YELLOW);
            draw_circle(fx, fy, 2.0, YELLOW);
        }
    }
}

fn draw_drone(
    view: &Viewport,
    assets: &Assets,
    id: u32,
    username: String,
    drone: &DroneState,
    is_own: bool,
) {
    let mut color = drone_color(id);
    if drone.status == DroneStatus::Completed {
        color.a = 0.5;
    }
    let (px, py) = drone.draw_pos();
    let (sx, sy) = view.to_screen(px, py);

    // Drawn radius in pixels, used to place the ring and the label.
    let radius = match &assets.drone {
        // The same texture for every drone; the tint colours it, so it should be white or grey.
        Some(texture) => {
            let size = (DRONE_SPRITE_UNITS * view.scale).max(MIN_SPRITE_PX);
            draw_sprite(texture, sx, sy, size, color, drone.heading - SPRITE_FACING);
            size / 2.0
        }
        None => {
            let radius = (DRONE_RADIUS * view.scale).max(MIN_DRONE_PX);
            draw_circle(sx, sy, radius, color);
            draw_circle_lines(sx, sy, radius, 1.0, BLACK);
            radius
        }
    };

    // The player's own drone gets a ring, since colours are no longer reserved for it.
    if is_own {
        //     draw_circle_lines(sx, sy, radius + 3.0, 2.0, WHITE);
        // }
        draw_text(
            format!("#{username}"),
            sx + radius + 2.0,
            sy - radius,
            16.0,
            WHITE,
        );
    }
}

fn drone_color(id: u32) -> Color {
    DRONE_PALETTE[id as usize % DRONE_PALETTE.len()]
}

/// Draw `texture` centred on (cx, cy), `width_px` wide, keeping its aspect ratio.
/// `tint` is multiplied with the texture's colours; `WHITE` leaves it unchanged.
fn draw_sprite(texture: &Texture2D, cx: f32, cy: f32, width_px: f32, tint: Color, rotation: f32) {
    let height_px = width_px * texture.height() / texture.width();
    draw_texture_ex(
        texture,
        cx - width_px / 2.0,
        cy - height_px / 2.0,
        tint,
        DrawTextureParams {
            dest_size: Some(vec2(width_px, height_px)),
            rotation,
            ..Default::default()
        },
    );
}

/// Area on the right of the window reserved for the chat.
fn chat_rect(view: &Viewport, world: &World) -> Rect {
    let w = panel_width();
    Rect::new(
        screen_width() - MARGIN_PX - w,
        view.origin_y,
        w,
        world.map_h * view.scale,
    )
}
