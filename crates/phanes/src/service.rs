//! Names of the services behind the IP filter, for logs and push notifications.

use strum::EnumIter;

/// The services behind the IP filter.
#[derive(Debug, Clone, Copy, EnumIter, PartialEq, Eq)]
pub enum Service {
    Gnosis,
    Celestia,
}

impl Service {
    pub fn chinese_name(self) -> &'static str {
        match self {
            Self::Gnosis => "神之心请求",
            Self::Celestia => "天空岛监控连接",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn service_names_in_chinese() {
        assert_eq!(Service::Gnosis.chinese_name(), "神之心请求");
        assert_eq!(Service::Celestia.chinese_name(), "天空岛监控连接");
    }
}
