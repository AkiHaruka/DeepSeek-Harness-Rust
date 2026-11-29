//! Request-image geometry aligned with `@deepseek-ai/dsh-attachment/request-projection`
//! and `@deepseek-ai/dsh-llm-deepseek/image-tokens`.

use crate::types::{DEFAULT_REQUEST_IMAGE_TARGET_BYTES, DeepSeekCatalogModel, ImagePixelBudget};

/// Vision patch edge in pixels.
const PATCH_SIZE: usize = 14;
/// Per-axis patch-to-token downsampling ratio.
const DOWNSAMPLE_RATIO: usize = 3;
/// Provider cap on tokens for one request image.
const MAX_IMAGE_TOKENS: usize = 1024;
/// Total-pixel floor; smaller images are scaled up before grid projection.
const MIN_PIXELS: usize = 544 * 544;
/// Pixels covered by one token cell along either axis.
const CELL_SIZE: usize = PATCH_SIZE * DOWNSAMPLE_RATIO;
/// Provider per-side limit on a request image.
pub const REQUEST_IMAGE_MAX_DIMENSION: usize = 4096;
/// Pixel budget a `"low"` route resolves to.
pub const DEFAULT_LOW_DETAIL_IMAGE_PIXEL_BUDGET: usize = 512 * 512;

/// Integer width and height of one projected image.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProjectedDimensions {
    pub width: usize,
    pub height: usize,
}

/// Aspect-preserving dimensions within a total-pixel cap; small images are not
/// enlarged.
pub fn request_image_dimensions(
    width: usize,
    height: usize,
    max_pixels: usize,
) -> ProjectedDimensions {
    if width == 0 || height == 0 {
        return ProjectedDimensions { width, height };
    }
    let pixels = (width * height) as f64;
    let scale = (max_pixels as f64 / pixels).sqrt().min(1.0);
    if scale >= 1.0 {
        return ProjectedDimensions { width, height };
    }
    if width >= height {
        let mut projected_width = ((width as f64 * scale).floor() as usize).max(1);
        let mut projected_height = project_round(projected_width, height, width);
        while projected_width * projected_height > max_pixels && projected_width > 1 {
            projected_width -= 1;
            projected_height = project_round(projected_width, height, width);
        }
        return ProjectedDimensions {
            width: projected_width,
            height: projected_height,
        };
    }
    let mut projected_height = ((height as f64 * scale).floor() as usize).max(1);
    let mut projected_width = project_round(projected_height, width, height);
    while projected_width * projected_height > max_pixels && projected_height > 1 {
        projected_height -= 1;
        projected_width = project_round(projected_height, width, height);
    }
    ProjectedDimensions {
        width: projected_width,
        height: projected_height,
    }
}

fn project_round(edge: usize, numerator: usize, denominator: usize) -> usize {
    ((edge as f64 * numerator as f64 / denominator as f64).round() as usize).max(1)
}

/// Aspect-preserving dimensions with an exact long edge; the short edge rounds
/// to the nearest pixel.
pub fn long_edge_dimensions(width: usize, height: usize, long_edge: usize) -> ProjectedDimensions {
    if long_edge >= width.max(height) {
        return ProjectedDimensions { width, height };
    }
    if width >= height {
        ProjectedDimensions {
            width: long_edge,
            height: project_round(long_edge, height, width),
        }
    } else {
        ProjectedDimensions {
            width: project_round(long_edge, width, height),
            height: long_edge,
        }
    }
}

fn int_div(value: usize, divisor: usize) -> usize {
    value / divisor
}

fn ceil_div(value: usize, divisor: usize) -> usize {
    value.div_ceil(divisor)
}

fn grid_tokens(grid_height: usize, grid_width: usize) -> usize {
    grid_height * (grid_width + 1) + 2
}

fn grid_cells(padded_length: usize) -> usize {
    ceil_div(int_div(padded_length, PATCH_SIZE), DOWNSAMPLE_RATIO)
}

struct GridResize {
    num_tokens: usize,
    best_height: usize,
    best_width: usize,
}

fn solve_resize_ratio(height: usize, width: usize, budget: usize) -> GridResize {
    let aspect = height as f64 / width as f64;
    let ideal_grid_width = ((budget as f64 - 2.0) / aspect + 0.25).sqrt() - 0.5;
    let ideal_grid_height = ideal_grid_width * aspect;
    let (best_height, best_width) = if ideal_grid_width < 1.0 {
        let solved_grid_height = int_div(budget - 2, 2);
        (solved_grid_height * CELL_SIZE, CELL_SIZE)
    } else if ideal_grid_height < 1.0 {
        let solved_grid_width = int_div(budget - 2, 1) - 1;
        (CELL_SIZE, solved_grid_width * CELL_SIZE)
    } else {
        let solved_grid_width = ideal_grid_width.trunc();
        let solved_grid_height = ideal_grid_height.trunc();
        let scale = (solved_grid_width * CELL_SIZE as f64 / width as f64)
            .min(solved_grid_height * CELL_SIZE as f64 / height as f64);
        (
            (height as f64 * scale / PATCH_SIZE as f64).trunc() as usize * PATCH_SIZE,
            (width as f64 * scale / PATCH_SIZE as f64).trunc() as usize * PATCH_SIZE,
        )
    };
    GridResize {
        num_tokens: grid_tokens(grid_cells(best_height), grid_cells(best_width)),
        best_height,
        best_width,
    }
}

fn safe_resize(
    height: usize,
    width: usize,
    padded_height: usize,
    padded_width: usize,
) -> GridResize {
    let direct_tokens = grid_tokens(grid_cells(padded_height), grid_cells(padded_width));
    if direct_tokens <= MAX_IMAGE_TOKENS {
        return GridResize {
            num_tokens: direct_tokens,
            best_height: padded_height,
            best_width: padded_width,
        };
    }
    solve_resize_ratio(height, width, MAX_IMAGE_TOKENS)
}

/// Dimensions the harness sends so the provider keeps the whole image.
pub fn deep_seek_request_image_dimensions(width: usize, height: usize) -> ProjectedDimensions {
    let padded_width = ceil_div(width, PATCH_SIZE) * PATCH_SIZE;
    let padded_height = ceil_div(height, PATCH_SIZE) * PATCH_SIZE;
    if grid_tokens(grid_cells(padded_height), grid_cells(padded_width)) <= MAX_IMAGE_TOKENS {
        return ProjectedDimensions { width, height };
    }
    let solved = solve_resize_ratio(height, width, MAX_IMAGE_TOKENS);
    let long_edge = if width >= height {
        solved.best_width
    } else {
        solved.best_height
    };
    long_edge_dimensions(width, height, long_edge)
}

/// Vision tokens DeepSeek charges for one request image.
pub fn deep_seek_image_tokens(width: usize, height: usize) -> usize {
    resize_once(width, height).num_tokens
}

fn resize_once(width: usize, height: usize) -> GridResize {
    let mut scaled_width = width;
    let mut scaled_height = height;
    let pixels = scaled_width * scaled_height;
    if pixels < MIN_PIXELS && pixels > 0 {
        let scale = (MIN_PIXELS as f64 / pixels as f64).sqrt();
        scaled_width = (scaled_width as f64 * scale).trunc() as usize;
        scaled_height = (scaled_height as f64 * scale).trunc() as usize;
    }
    let padded_width = ceil_div(scaled_width, PATCH_SIZE) * PATCH_SIZE;
    let padded_height = ceil_div(scaled_height, PATCH_SIZE) * PATCH_SIZE;
    safe_resize(scaled_height, scaled_width, padded_height, padded_width)
}

/// Request dimensions and encoded-byte target one route applies to one image.
pub fn resolve_request_image_target(
    model: &DeepSeekCatalogModel,
    width: usize,
    height: usize,
) -> (ProjectedDimensions, u64) {
    let budget = match model.image_pixel_budget {
        Some(ImagePixelBudget::Low) => Some(DEFAULT_LOW_DETAIL_IMAGE_PIXEL_BUDGET as u64),
        Some(ImagePixelBudget::Pixels(pixels)) => Some(pixels),
        None => None,
    };
    let projected = match budget {
        Some(budget) => {
            request_image_dimensions(width, height, budget.min(usize::MAX as u64) as usize)
        }
        None => deep_seek_request_image_dimensions(width, height),
    };
    let capped = if projected.width.max(projected.height) > REQUEST_IMAGE_MAX_DIMENSION {
        long_edge_dimensions(width, height, REQUEST_IMAGE_MAX_DIMENSION)
    } else {
        projected
    };
    let target = model
        .image_target_bytes
        .unwrap_or(DEFAULT_REQUEST_IMAGE_TARGET_BYTES);
    (capped, target)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{DeepSeekCatalogModel, ImagePixelBudget};

    fn model(budget: Option<ImagePixelBudget>) -> DeepSeekCatalogModel {
        DeepSeekCatalogModel {
            input_modalities: vec!["text".into(), "image".into()],
            image_pixel_budget: budget,
            ..DeepSeekCatalogModel::default()
        }
    }

    /// Values produced by the installed upstream build for the same inputs.
    #[test]
    fn projection_matches_the_upstream_oracle() {
        for (w, h, low_w, low_h) in [
            (1usize, 1usize, 1usize, 1usize),
            (544, 544, 512, 512),
            (800, 600, 591, 443),
            (1024, 1024, 512, 512),
            (1600, 900, 682, 384),
            (4096, 4096, 512, 512),
            (8192, 1024, 1448, 181),
            (10000, 300, 2949, 88),
            (300, 10000, 88, 2949),
        ] {
            let (projected, target) =
                resolve_request_image_target(&model(Some(ImagePixelBudget::Low)), w, h);
            assert_eq!(
                (projected.width, projected.height),
                (low_w, low_h),
                "low budget {w}x{h}"
            );
            assert_eq!(target, DEFAULT_REQUEST_IMAGE_TARGET_BYTES);
        }
        for (w, h, out_w, out_h) in [
            (1usize, 1usize, 1usize, 1usize),
            (544, 544, 544, 544),
            (800, 600, 800, 600),
            (1024, 1024, 1024, 1024),
            (1600, 900, 1600, 900),
            (4096, 4096, 1302, 1302),
            (8192, 1024, 3696, 462),
            (10000, 300, 4096, 123),
            (300, 10000, 123, 4096),
        ] {
            let (projected, _) = resolve_request_image_target(&model(None), w, h);
            assert_eq!(
                (projected.width, projected.height),
                (out_w, out_h),
                "grid budget {w}x{h}"
            );
        }
    }

    #[test]
    fn pixel_budget_overrides_the_token_grid() {
        let default = resolve_request_image_target(&model(None), 1600, 900).0;
        let square = resolve_request_image_target(
            &model(Some(ImagePixelBudget::Pixels(262_144))),
            1600,
            900,
        )
        .0;
        assert_eq!((default.width, default.height), (1600, 900));
        assert_eq!((square.width, square.height), (682, 384));
    }

    #[test]
    fn vision_tokens_match_the_upstream_oracle() {
        for (w, h, tokens) in [
            (100usize, 100usize, 184usize),
            (800, 600, 317),
            (1600, 900, 882),
            (4096, 4096, 994),
        ] {
            assert_eq!(deep_seek_image_tokens(w, h), tokens, "{w}x{h}");
        }
    }

    #[test]
    fn dims_are_capped_at_the_provider_per_side_limit() {
        assert_eq!(
            long_edge_dimensions(10000, 300, REQUEST_IMAGE_MAX_DIMENSION).width,
            4096
        );
        assert_eq!(
            long_edge_dimensions(300, 10000, REQUEST_IMAGE_MAX_DIMENSION).height,
            4096
        );
        assert_eq!(
            long_edge_dimensions(800, 600, REQUEST_IMAGE_MAX_DIMENSION).width,
            800
        );
    }
}
