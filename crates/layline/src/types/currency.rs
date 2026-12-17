use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::{Display, EnumString};

#[derive(
    Archive,
    Clone,
    Copy,
    Debug,
    Deserialize,
    Display,
    EnumString,
    Eq,
    Hash,
    PartialEq,
    RkyvDeserialize,
    RkyvSerialize,
    Serialize,
)]
#[serde(rename_all = "UPPERCASE")]
#[strum(serialize_all = "UPPERCASE")]
pub enum Currency {
    Aaoi,
    Aapl,
    Ada,
    Ake,
    Alab,
    Amat,
    Amd,
    Amzn,
    Ant,
    App,
    Arm,
    Asml,
    Asts,
    Avgo,
    Axti,
    Baba,
    Be,
    Bito,
    Bmnr,
    Bnb,
    Bnc,
    Btc,
    Cbrs,
    Cohr,
    Coin,
    Cost,
    Crcl,
    Crdo,
    Crwd,
    Crwv,
    Cxmt,
    Dell,
    Djt,
    Doge,
    Dram,
    Ena,
    Eth,
    Evaa,
    Ewt,
    Ewy,
    Flnc,
    Gigadev,
    Glw,
    Googl,
    Hk0700,
    Hk1810,
    Hood,
    Hype,
    Hyundai,
    Ibm,
    Init,
    Intc,
    Intw,
    Iren,
    Jct,
    Koru,
    Kstr,
    Link,
    Lite,
    Lly,
    Lrcx,
    Meta,
    Minimax,
    Mmt,
    Mrna,
    Mrvl,
    Msft,
    Mstr,
    Mstu,
    Mu,
    Muu,
    Mvll,
    Nbis,
    Near,
    Nflx,
    Nvda,
    Nvdl,
    Onds,
    Orcl,
    Panw,
    Pieverse,
    Pltr,
    Qcom,
    Qqq,
    Ram,
    Rklb,
    Samsung,
    Shaz,
    Skdd,
    Skhy,
    Skhynix,
    Skuu,
    Smci,
    Sndk,
    Snxx,
    Sol,
    Soxl,
    Soxs,
    Spcx,
    Spy,
    Sqqq,
    Strc,
    Stxx,
    Sui,
    Tencent,
    Tqqq,
    Tsla,
    Tsm,
    Ttwo,
    Uni,
    Unitree,
    Usar,
    Usdc,
    Usdt,
    Uvxy,
    Wdc,
    Xrp,
    Zec,
    Zhipu,
    Zhongji,
}

impl Currency {
    /// Whether this currency names a stock rather than a crypto asset.
    pub fn is_stock_currency(self) -> bool {
        matches!(
            self,
            Currency::Aaoi
                | Currency::Aapl
                | Currency::Alab
                | Currency::Amat
                | Currency::Amd
                | Currency::Amzn
                | Currency::Ant
                | Currency::App
                | Currency::Arm
                | Currency::Asml
                | Currency::Asts
                | Currency::Avgo
                | Currency::Axti
                | Currency::Baba
                | Currency::Be
                | Currency::Bito
                | Currency::Bmnr
                | Currency::Bnc
                | Currency::Cbrs
                | Currency::Cohr
                | Currency::Coin
                | Currency::Cost
                | Currency::Crcl
                | Currency::Crdo
                | Currency::Crwd
                | Currency::Crwv
                | Currency::Cxmt
                | Currency::Dell
                | Currency::Djt
                | Currency::Dram
                | Currency::Ewt
                | Currency::Ewy
                | Currency::Flnc
                | Currency::Gigadev
                | Currency::Glw
                | Currency::Googl
                | Currency::Hk0700
                | Currency::Hk1810
                | Currency::Hood
                | Currency::Hyundai
                | Currency::Ibm
                | Currency::Intc
                | Currency::Intw
                | Currency::Iren
                | Currency::Koru
                | Currency::Kstr
                | Currency::Lite
                | Currency::Lly
                | Currency::Lrcx
                | Currency::Meta
                | Currency::Minimax
                | Currency::Mrna
                | Currency::Mrvl
                | Currency::Msft
                | Currency::Mstr
                | Currency::Mstu
                | Currency::Mu
                | Currency::Muu
                | Currency::Mvll
                | Currency::Nbis
                | Currency::Nflx
                | Currency::Nvda
                | Currency::Nvdl
                | Currency::Onds
                | Currency::Orcl
                | Currency::Panw
                | Currency::Pltr
                | Currency::Qcom
                | Currency::Qqq
                | Currency::Ram
                | Currency::Rklb
                | Currency::Samsung
                | Currency::Shaz
                | Currency::Skdd
                | Currency::Skhy
                | Currency::Skhynix
                | Currency::Skuu
                | Currency::Smci
                | Currency::Sndk
                | Currency::Snxx
                | Currency::Soxl
                | Currency::Soxs
                | Currency::Spcx
                | Currency::Spy
                | Currency::Sqqq
                | Currency::Strc
                | Currency::Stxx
                | Currency::Tencent
                | Currency::Tqqq
                | Currency::Tsla
                | Currency::Tsm
                | Currency::Ttwo
                | Currency::Unitree
                | Currency::Usar
                | Currency::Uvxy
                | Currency::Wdc
                | Currency::Zhipu
                | Currency::Zhongji
        )
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    #[test]
    fn every_currency_round_trips_between_display_and_parse() {
        for (currency, text) in [
            (Currency::Aaoi, "AAOI"),
            (Currency::Aapl, "AAPL"),
            (Currency::Ada, "ADA"),
            (Currency::Ake, "AKE"),
            (Currency::Alab, "ALAB"),
            (Currency::Amat, "AMAT"),
            (Currency::Amd, "AMD"),
            (Currency::Amzn, "AMZN"),
            (Currency::Ant, "ANT"),
            (Currency::App, "APP"),
            (Currency::Arm, "ARM"),
            (Currency::Asml, "ASML"),
            (Currency::Asts, "ASTS"),
            (Currency::Avgo, "AVGO"),
            (Currency::Axti, "AXTI"),
            (Currency::Baba, "BABA"),
            (Currency::Be, "BE"),
            (Currency::Bito, "BITO"),
            (Currency::Bmnr, "BMNR"),
            (Currency::Bnb, "BNB"),
            (Currency::Bnc, "BNC"),
            (Currency::Btc, "BTC"),
            (Currency::Cbrs, "CBRS"),
            (Currency::Cohr, "COHR"),
            (Currency::Coin, "COIN"),
            (Currency::Cost, "COST"),
            (Currency::Crcl, "CRCL"),
            (Currency::Crdo, "CRDO"),
            (Currency::Crwd, "CRWD"),
            (Currency::Crwv, "CRWV"),
            (Currency::Cxmt, "CXMT"),
            (Currency::Dell, "DELL"),
            (Currency::Djt, "DJT"),
            (Currency::Doge, "DOGE"),
            (Currency::Dram, "DRAM"),
            (Currency::Ena, "ENA"),
            (Currency::Eth, "ETH"),
            (Currency::Evaa, "EVAA"),
            (Currency::Ewt, "EWT"),
            (Currency::Ewy, "EWY"),
            (Currency::Flnc, "FLNC"),
            (Currency::Gigadev, "GIGADEV"),
            (Currency::Glw, "GLW"),
            (Currency::Googl, "GOOGL"),
            (Currency::Hk0700, "HK0700"),
            (Currency::Hk1810, "HK1810"),
            (Currency::Hood, "HOOD"),
            (Currency::Hype, "HYPE"),
            (Currency::Hyundai, "HYUNDAI"),
            (Currency::Ibm, "IBM"),
            (Currency::Init, "INIT"),
            (Currency::Intc, "INTC"),
            (Currency::Intw, "INTW"),
            (Currency::Iren, "IREN"),
            (Currency::Jct, "JCT"),
            (Currency::Koru, "KORU"),
            (Currency::Kstr, "KSTR"),
            (Currency::Link, "LINK"),
            (Currency::Lite, "LITE"),
            (Currency::Lly, "LLY"),
            (Currency::Lrcx, "LRCX"),
            (Currency::Meta, "META"),
            (Currency::Minimax, "MINIMAX"),
            (Currency::Mmt, "MMT"),
            (Currency::Mrna, "MRNA"),
            (Currency::Mrvl, "MRVL"),
            (Currency::Msft, "MSFT"),
            (Currency::Mstr, "MSTR"),
            (Currency::Mstu, "MSTU"),
            (Currency::Mu, "MU"),
            (Currency::Muu, "MUU"),
            (Currency::Mvll, "MVLL"),
            (Currency::Nbis, "NBIS"),
            (Currency::Near, "NEAR"),
            (Currency::Nflx, "NFLX"),
            (Currency::Nvda, "NVDA"),
            (Currency::Nvdl, "NVDL"),
            (Currency::Onds, "ONDS"),
            (Currency::Orcl, "ORCL"),
            (Currency::Panw, "PANW"),
            (Currency::Pieverse, "PIEVERSE"),
            (Currency::Pltr, "PLTR"),
            (Currency::Qcom, "QCOM"),
            (Currency::Qqq, "QQQ"),
            (Currency::Ram, "RAM"),
            (Currency::Rklb, "RKLB"),
            (Currency::Samsung, "SAMSUNG"),
            (Currency::Shaz, "SHAZ"),
            (Currency::Skdd, "SKDD"),
            (Currency::Skhy, "SKHY"),
            (Currency::Skhynix, "SKHYNIX"),
            (Currency::Skuu, "SKUU"),
            (Currency::Smci, "SMCI"),
            (Currency::Sndk, "SNDK"),
            (Currency::Snxx, "SNXX"),
            (Currency::Sol, "SOL"),
            (Currency::Soxl, "SOXL"),
            (Currency::Soxs, "SOXS"),
            (Currency::Spcx, "SPCX"),
            (Currency::Spy, "SPY"),
            (Currency::Sqqq, "SQQQ"),
            (Currency::Strc, "STRC"),
            (Currency::Stxx, "STXX"),
            (Currency::Sui, "SUI"),
            (Currency::Tencent, "TENCENT"),
            (Currency::Tqqq, "TQQQ"),
            (Currency::Tsla, "TSLA"),
            (Currency::Tsm, "TSM"),
            (Currency::Ttwo, "TTWO"),
            (Currency::Uni, "UNI"),
            (Currency::Unitree, "UNITREE"),
            (Currency::Usar, "USAR"),
            (Currency::Usdc, "USDC"),
            (Currency::Usdt, "USDT"),
            (Currency::Uvxy, "UVXY"),
            (Currency::Wdc, "WDC"),
            (Currency::Xrp, "XRP"),
            (Currency::Zec, "ZEC"),
            (Currency::Zhipu, "ZHIPU"),
            (Currency::Zhongji, "ZHONGJI"),
        ] {
            assert_eq!(text, currency.to_string());
            assert_eq!(Ok(currency), Currency::from_str(text));
        }
    }

    #[test]
    fn stock_currencies_are_distinguished_from_crypto() {
        assert!(Currency::Aapl.is_stock_currency());
        assert!(Currency::Hk0700.is_stock_currency());
        assert!(!Currency::Btc.is_stock_currency());
        assert!(!Currency::Usdt.is_stock_currency());
    }
}
