use base64::{Engine, engine::general_purpose::STANDARD};
use dsh_attachment::{
    AttachmentStore, DEFAULT_MAX_IMAGE_BYTES, DEFAULT_MAX_IMAGES_PER_MESSAGE,
    DEFAULT_MAX_MESSAGE_IMAGE_BYTES,
};
use dsh_cordis::Context;
use dsh_llm::ContentBlock;
use serde::Deserialize;
use serde_json::Value;

type RpcError = (i64, String);

pub(crate) struct PromptInput {
    pub session_id: String,
    pub time_zone: Option<String>,
    blocks: Vec<PromptBlock>,
}

enum PromptBlock {
    Durable(ContentBlock),
    Encoded(EncodedImage),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EncodedImage {
    data: String,
    mime_type: String,
    name: Option<String>,
}

pub(crate) fn resolve_time_zone(zone: Option<&Value>, sample_process: bool) -> Result<Option<String>, RpcError> {
    match zone {
        Some(Value::String(z)) => known_time_zone(z)
            .map(Some)
            .ok_or_else(|| invalid(format!("timeZone must be UTC or a valid IANA Area/Location name: {:?}", z))),
        Some(_) => Err(invalid("timeZone must be a string")),
        None if sample_process => Ok(iana_time_zone::get_timezone().ok().and_then(|z| known_time_zone(&z))),
        None => Ok(None),
    }
}

impl PromptInput {
    pub fn parse(params: &Value) -> Result<Self, RpcError> {
        let session_id = params
            .get("sessionId")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| invalid("non-empty sessionId required"))?
            .to_owned();
        let time_zone = resolve_time_zone(params.get("timeZone"), true)?;
        let blocks = params
            .get("contentBlocks")
            .or_else(|| params.get("content"))
            .and_then(Value::as_array)
            .ok_or_else(|| invalid("contentBlocks array required"))?
            .iter()
            .map(parse_block)
            .collect::<Result<Vec<_>, _>>()?;
        if blocks.iter().filter(|block| matches!(block, PromptBlock::Encoded(_))).count()
            > DEFAULT_MAX_IMAGES_PER_MESSAGE
        {
            return Err(invalid("too many inline images"));
        }
        Ok(Self { session_id, time_zone, blocks })
    }

    pub fn command_line(&self) -> Option<&str> {
        let mut text = None;
        for block in &self.blocks {
            match block {
                PromptBlock::Durable(ContentBlock::Text { text: line }) if text.is_none() => {
                    text = Some(line.trim());
                }
                PromptBlock::Encoded(_) => {}
                _ => return None,
            }
        }
        text.filter(|line| line.starts_with('/'))
    }

    pub async fn admit(self, ctx: &Context) -> Result<Vec<ContentBlock>, RpcError> {
        if self.blocks.iter().all(|block| matches!(block, PromptBlock::Durable(_))) {
            return Ok(self.blocks.into_iter().filter_map(|block| match block {
                PromptBlock::Durable(block) => Some(block),
                PromptBlock::Encoded(_) => None,
            }).collect());
        }
        let store = ctx
            .get::<AttachmentStore>()
            .ok_or_else(|| (-32603, "SDK image prompt requires an attachment store".to_owned()))?;
        tokio::task::spawn_blocking(move || {
            let mut admitted = Vec::with_capacity(self.blocks.len());
            let mut image_bytes = 0;
            for block in self.blocks {
                match block {
                    PromptBlock::Durable(block) => admitted.push(block),
                    PromptBlock::Encoded(image) => {
                        let bytes = STANDARD.decode(&image.data).map_err(|_| invalid("invalid image base64"))?;
                        image_bytes += bytes.len();
                        if image_bytes > DEFAULT_MAX_MESSAGE_IMAGE_BYTES {
                            return Err(invalid("aggregate image bytes exceed the message limit"));
                        }
                        let attachment = store
                            .save_image(&bytes, Some(&image.mime_type), image.name.as_deref())
                            .map_err(|err| invalid(err.to_string()))?;
                        admitted.push(ContentBlock::Image {
                            attachment: serde_json::to_value(attachment)
                                .map_err(|err| (-32603, err.to_string()))?,
                            offloaded: None,
                        });
                    }
                }
            }
            Ok(admitted)
        }).await.map_err(|err| (-32603, err.to_string()))?
    }
}

fn parse_block(value: &Value) -> Result<PromptBlock, RpcError> {
    let kind = value.get("type").and_then(Value::as_str).filter(|kind| !kind.is_empty())
        .ok_or_else(|| invalid("each prompt block requires a type"))?;
    if kind == "image" && value.get("data").is_some() {
        let image: EncodedImage = serde_json::from_value(value.clone())
            .map_err(|err| invalid(err.to_string()))?;
        if !matches!(image.mime_type.as_str(), "image/png" | "image/jpeg" | "image/webp" | "image/gif") {
            return Err(invalid("invalid inline image MIME type"));
        }
        if image.data.len() > DEFAULT_MAX_IMAGE_BYTES.div_ceil(3) * 4 {
            return Err(invalid("inline image is too large"));
        }
        return Ok(PromptBlock::Encoded(image));
    }
    let block: ContentBlock = serde_json::from_value(value.clone())
        .map_err(|err| invalid(err.to_string()))?;
    if matches!(block, ContentBlock::Other(_))
        && matches!(kind, "text" | "reasoning" | "image" | "file" | "tool-call" | "tool-addition" | "tool-removal")
    {
        return Err(invalid(format!("malformed {kind} content block")));
    }
    Ok(PromptBlock::Durable(block))
}

fn is_iana_area_location(zone: &str) -> bool {
    let mut segments = zone.split('/');
    let Some(first) = segments.next() else {
        return false;
    };
    let valid_char = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'+' | b'.' | b'-');
    if first.is_empty()
        || !first.as_bytes()[0].is_ascii_alphabetic()
        || !first.bytes().all(valid_char)
    {
        return false;
    }
    let mut rest_count = 0usize;
    for seg in segments {
        if seg.is_empty() || !seg.bytes().all(valid_char) {
            return false;
        }
        rest_count += 1;
    }
    rest_count >= 1
}

/// Canonical IANA alias table matching V8/ICU `Intl.DateTimeFormat().resolvedOptions().timeZone`
/// (`canonicalClientTimeZone` in `@deepseek-ai/dsh-util-time`).
fn canonical_time_zone_alias(name: &str) -> &str {
    match name {
        "Africa/Asmara" => "Africa/Asmera",
        "Africa/Timbuktu" => "Africa/Bamako",
        "America/Argentina/Buenos_Aires" => "America/Buenos_Aires",
        "America/Argentina/Catamarca" | "America/Argentina/ComodRivadavia" => "America/Catamarca",
        "America/Argentina/Cordoba" | "America/Rosario" => "America/Cordoba",
        "America/Argentina/Jujuy" => "America/Jujuy",
        "America/Argentina/Mendoza" => "America/Mendoza",
        "America/Atikokan" => "America/Coral_Harbour",
        "America/Atka" | "US/Aleutian" => "America/Adak",
        "America/Ensenada" | "America/Santa_Isabel" | "Mexico/BajaNorte" => "America/Tijuana",
        "America/Fort_Wayne" | "America/Indiana/Indianapolis" | "US/East-Indiana" => {
            "America/Indianapolis"
        }
        "America/Kentucky/Louisville" => "America/Louisville",
        "America/Knox_IN" | "US/Indiana-Starke" => "America/Indiana/Knox",
        "America/Montreal" | "America/Nipigon" | "America/Thunder_Bay" | "Canada/Eastern" => {
            "America/Toronto"
        }
        "America/Nuuk" => "America/Godthab",
        "America/Pangnirtung" => "America/Iqaluit",
        "America/Porto_Acre" | "Brazil/Acre" => "America/Rio_Branco",
        "America/Rainy_River" | "Canada/Central" => "America/Winnipeg",
        "America/Shiprock" | "US/Mountain" => "America/Denver",
        "America/Virgin" => "America/St_Thomas",
        "America/Yellowknife" | "Canada/Mountain" => "America/Edmonton",
        "Antarctica/South_Pole" => "Antarctica/McMurdo",
        "Asia/Ashkhabad" => "Asia/Ashgabat",
        "Asia/Chongqing" | "Asia/Chungking" | "Asia/Harbin" => "Asia/Shanghai",
        "Asia/Choibalsan" | "Asia/Ulan_Bator" => "Asia/Ulaanbaatar",
        "Asia/Dacca" => "Asia/Dhaka",
        "Asia/Ho_Chi_Minh" => "Asia/Saigon",
        "Asia/Istanbul" => "Europe/Istanbul",
        "Asia/Kashgar" => "Asia/Urumqi",
        "Asia/Kathmandu" => "Asia/Katmandu",
        "Asia/Kolkata" => "Asia/Calcutta",
        "Asia/Macao" => "Asia/Macau",
        "Asia/Tel_Aviv" => "Asia/Jerusalem",
        "Asia/Thimbu" => "Asia/Thimphu",
        "Asia/Ujung_Pandang" => "Asia/Makassar",
        "Asia/Yangon" => "Asia/Rangoon",
        "Atlantic/Faroe" => "Atlantic/Faeroe",
        "Atlantic/Jan_Mayen" => "Arctic/Longyearbyen",
        "Australia/ACT" | "Australia/Canberra" | "Australia/NSW" => "Australia/Sydney",
        "Australia/Currie" | "Australia/Tasmania" => "Australia/Hobart",
        "Australia/LHI" => "Australia/Lord_Howe",
        "Australia/North" => "Australia/Darwin",
        "Australia/Queensland" => "Australia/Brisbane",
        "Australia/South" => "Australia/Adelaide",
        "Australia/Victoria" => "Australia/Melbourne",
        "Australia/West" => "Australia/Perth",
        "Australia/Yancowinna" => "Australia/Broken_Hill",
        "Brazil/DeNoronha" => "America/Noronha",
        "Brazil/East" => "America/Sao_Paulo",
        "Brazil/West" => "America/Manaus",
        "Canada/Atlantic" => "America/Halifax",
        "Canada/Newfoundland" => "America/St_Johns",
        "Canada/Pacific" => "America/Vancouver",
        "Canada/Saskatchewan" => "America/Regina",
        "Canada/Yukon" => "America/Whitehorse",
        "Chile/Continental" => "America/Santiago",
        "Chile/EasterIsland" => "Pacific/Easter",
        "Etc/GMT" | "Etc/GMT+0" | "Etc/GMT-0" | "Etc/GMT0" | "Etc/Greenwich" | "Etc/UCT"
        | "Etc/UTC" | "Etc/Universal" | "Etc/Zulu" => "UTC",
        "Europe/Belfast" => "Europe/London",
        "Europe/Kyiv" | "Europe/Uzhgorod" | "Europe/Zaporozhye" => "Europe/Kiev",
        "Europe/Nicosia" => "Asia/Nicosia",
        "Europe/Tiraspol" => "Europe/Chisinau",
        "Mexico/BajaSur" => "America/Mazatlan",
        "Mexico/General" => "America/Mexico_City",
        "Pacific/Chuuk" | "Pacific/Yap" => "Pacific/Truk",
        "Pacific/Johnston" | "US/Hawaii" => "Pacific/Honolulu",
        "Pacific/Kanton" => "Pacific/Enderbury",
        "Pacific/Pohnpei" => "Pacific/Ponape",
        "Pacific/Samoa" | "US/Samoa" => "Pacific/Pago_Pago",
        "US/Alaska" => "America/Anchorage",
        "US/Arizona" => "America/Phoenix",
        "US/Central" => "America/Chicago",
        "US/Eastern" => "America/New_York",
        "US/Michigan" => "America/Detroit",
        "US/Pacific" => "America/Los_Angeles",
        other => other,
    }
}

pub(crate) fn known_time_zone(zone: &str) -> Option<String> {
    if zone.is_empty() || zone.trim() != zone || zone == "Etc/Unknown" {
        return None;
    }
    if zone == "UTC" {
        return Some("UTC".to_owned());
    }
    if !is_iana_area_location(zone) {
        return None;
    }
    let tz = zone.parse::<chrono_tz::Tz>().ok().or_else(|| {
        chrono_tz::TZ_VARIANTS
            .iter()
            .copied()
            .find(|tz| tz.name().eq_ignore_ascii_case(zone))
    })?;
    Some(canonical_time_zone_alias(tz.name()).to_owned())
}

fn invalid(message: impl Into<String>) -> RpcError {
    (-32602, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_llm::MessageSource;
    use serde_json::json;

    #[tokio::test]
    async fn admits_inline_image_and_retains_order_and_time_zone_on_disk() {
        let ctx = Context::root();
        let temp = std::env::temp_dir().join(format!("dsh-sdk-image-{}", dsh_util::random_uuid()));
        let store = AttachmentStore::new(&ctx, Some(temp.clone()));
        let png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jX3sAAAAASUVORK5CYII=";
        let input = PromptInput::parse(&json!({
            "sessionId": "mixed",
            "timeZone": "Asia/Shanghai",
            "contentBlocks": [
                { "type": "text", "text": "first" },
                { "type": "image", "mimeType": "image/png", "name": "dot.png", "data": png },
                { "type": "text", "text": "last" }
            ]
        })).unwrap();
        let source = MessageSource::user_in_time_zone(input.time_zone.clone());
        let blocks = input.admit(&ctx).await.unwrap();
        assert!(matches!(&blocks[0], ContentBlock::Text { text } if text == "first"));
        assert!(matches!(&blocks[2], ContentBlock::Text { text } if text == "last"));
        let ContentBlock::Image { attachment, .. } = &blocks[1] else {
            panic!("expected a durable image reference");
        };
        let id = attachment["id"].as_str().unwrap();
        assert_eq!(store.read_blob(id).unwrap(), STANDARD.decode(png).unwrap());
        assert!(source.is_user());
        let wire = serde_json::to_value(&source).unwrap();
        assert_eq!(wire, json!({ "kind": "user", "clientTimeZone": "Asia/Shanghai" }));
        assert_eq!(serde_json::from_value::<MessageSource>(wire).unwrap(), source);
        ctx.dispose();
        let _ = std::fs::remove_dir_all(temp);
    }

    #[test]
    fn rejects_invalid_time_and_distinguishes_command_from_multiple_text_blocks() {
        let mut params = json!({
            "sessionId": "test",
            "timeZone": "Not/A_Time_Zone",
            "contentBlocks": [{ "type": "text", "text": " /compact " }]
        });
        assert_eq!(PromptInput::parse(&params).err().unwrap().0, -32602);
        params["timeZone"] = json!("UTC");
        assert_eq!(PromptInput::parse(&params).unwrap().command_line(), Some("/compact"));
        params["contentBlocks"].as_array_mut().unwrap().push(json!({ "type": "text", "text": "another block" }));
        assert_eq!(PromptInput::parse(&params).unwrap().command_line(), None);
    }
}
