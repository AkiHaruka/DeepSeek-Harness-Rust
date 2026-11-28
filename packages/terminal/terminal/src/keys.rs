//! Terminal input encoding: Kitty CSI-u and Windows `win32-input-mode`
//! aligned with `opencode-rune/crates/terminal/src/input.rs`.

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KeyModifiers {
    pub shift: bool,
    pub alt: bool,
    pub ctrl: bool,
    pub super_key: bool,
}

impl KeyModifiers {
    pub fn kitty_bits(self) -> u8 {
        let mut m = 0u8;
        if self.shift {
            m |= 1;
        }
        if self.alt {
            m |= 2;
        }
        if self.ctrl {
            m |= 4;
        }
        if self.super_key {
            m |= 8;
        }
        m
    }

    pub fn win32_control_state(self) -> u32 {
        let mut s = 0u32;
        if self.alt {
            s |= 0x0002;
        }
        if self.ctrl {
            s |= 0x0008;
        }
        if self.shift {
            s |= 0x0010;
        }
        s
    }
}

/// Encodes a Unicode key event using Kitty keyboard protocol CSI-u when modifiers are active,
/// or legacy ASCII control byte / UTF-8 for unmodified printable keys.
pub fn encode_kitty_csi_u(codepoint: u32, mods: KeyModifiers) -> Vec<u8> {
    let bits = mods.kitty_bits();
    if bits == 0 {
        if let Some(ch) = char::from_u32(codepoint) {
            return ch.to_string().into_bytes();
        }
        return Vec::new();
    }
    if mods.ctrl && !mods.alt && !mods.shift && !mods.super_key && codepoint <= 0x7f {
        let up = (codepoint as u8).to_ascii_uppercase();
        if up.is_ascii_uppercase() {
            return vec![up - b'@'];
        }
    }
    format!("\x1b[{};{}u", codepoint, bits + 1).into_bytes()
}

/// Encodes a key press/release in Windows ConPTY `win32-input-mode`
/// (`CSI Vk ; Sc ; Uc ; Kd ; Cs ; Rc _`).
pub fn encode_win32_input_mode(
    virtual_key: u16,
    scan_code: u16,
    unicode_char: u32,
    key_down: bool,
    mods: KeyModifiers,
    repeat_count: u16,
) -> Vec<u8> {
    format!(
        "\x1b[{};{};{};{};{};{}_",
        virtual_key,
        scan_code,
        unicode_char,
        u8::from(key_down),
        mods.win32_control_state(),
        repeat_count.max(1)
    )
    .into_bytes()
}

/// Windows Ctrl+Break signal sequence (VK_CANCEL = 0x03 in win32-input-mode or ETX `\x03`).
pub fn encode_ctrl_break(win32_input_mode: bool) -> Vec<u8> {
    if win32_input_mode {
        encode_win32_input_mode(0x03, 0, 0, true, KeyModifiers { ctrl: true, ..Default::default() }, 1)
    } else {
        vec![0x03]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_kitty_csi_u_and_win32_input_mode() {
        assert_eq!(
            encode_kitty_csi_u('a' as u32, KeyModifiers { ctrl: true, shift: true, ..Default::default() }),
            b"\x1b[97;6u"
        );
        assert_eq!(
            encode_kitty_csi_u('c' as u32, KeyModifiers { ctrl: true, ..Default::default() }),
            vec![0x03]
        );
        assert_eq!(
            encode_win32_input_mode(65, 30, 97, true, KeyModifiers { ctrl: true, ..Default::default() }, 1),
            b"\x1b[65;30;97;1;8;1_"
        );
        assert_eq!(
            encode_ctrl_break(true),
            b"\x1b[3;0;0;1;8;1_"
        );
    }
}
