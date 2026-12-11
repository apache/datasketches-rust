// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Regional web and mobile pipelines track per-user engagement in tuple sketches and ship compact
//! snapshots individually or as concatenated frames. The aggregator decodes each snapshot and
//! unions them in chronological batch order so the latest known channel wins for shared users.

use datasketches::codec::BytesReader;
use datasketches::codec::BytesWriter;
use datasketches::error::Error;
use datasketches::error::ErrorKind;
use datasketches::tuple::CompactTupleSketch;
use datasketches::tuple::SummaryCombinePolicy;
use datasketches::tuple::SummaryPolicy;
use datasketches::tuple::SummaryUpdatePolicy;
use datasketches::tuple::TupleSketchBuilder;
use datasketches::tuple::TupleSummaryValue;
use datasketches::tuple::TupleUnionBuilder;

struct EngagementEvent {
    clicked: bool,
    channel: &'static str,
}

#[derive(Clone, Debug, Default)]
struct UserEngagement {
    impressions: u64,
    clicks: u64,
    last_channel: String,
}

struct EngagementPolicy;

impl SummaryPolicy for EngagementPolicy {
    type Summary = UserEngagement;

    fn create(&self) -> UserEngagement {
        UserEngagement::default()
    }
}

impl SummaryUpdatePolicy<EngagementEvent> for EngagementPolicy {
    fn update(&self, summary: &mut UserEngagement, event: EngagementEvent) {
        summary.impressions += 1;
        summary.clicks += u64::from(event.clicked);
        if !event.channel.is_empty() {
            event.channel.clone_into(&mut summary.last_channel);
        }
    }
}

impl SummaryCombinePolicy for EngagementPolicy {
    fn combine(&self, summary: &mut UserEngagement, other: &UserEngagement) {
        summary.impressions += other.impressions;
        summary.clicks += other.clicks;
        if !other.last_channel.is_empty() {
            summary.last_channel.clone_from(&other.last_channel);
        }
    }
}

impl TupleSummaryValue for UserEngagement {
    fn serialized_size(&self) -> usize {
        8 + 8 + 4 + self.last_channel.len()
    }

    fn serialize_value(&self, writer: &mut BytesWriter) {
        let len = u32::try_from(self.last_channel.len()).expect("channel length must fit in u32");
        writer.write_u64_le(self.impressions);
        writer.write_u64_le(self.clicks);
        writer.write_u32_le(len);
        writer.write_slice(self.last_channel.as_bytes());
    }

    fn deserialize_value(reader: &mut BytesReader<'_>) -> Result<Self, Error> {
        let impressions = reader.read_u64_le()?;
        let clicks = reader.read_u64_le()?;
        let len = reader.read_u32_le()? as usize;
        let channel = std::str::from_utf8(reader.read_slice(len)?)
            .map_err(|_| Error::new(ErrorKind::InvalidData, "channel is not UTF-8"))?;
        Ok(Self {
            impressions,
            clicks,
            last_channel: channel.to_owned(),
        })
    }
}

fn main() -> Result<(), Error> {
    let mut web = TupleSketchBuilder::new(EngagementPolicy).build()?;
    let mut mobile = TupleSketchBuilder::new(EngagementPolicy).build()?;
    for (user, clicked) in [(1, false), (2, true), (2, false)] {
        web.update(
            user,
            EngagementEvent {
                clicked,
                channel: "web",
            },
        );
    }
    for (user, clicked, channel) in [(2, true, "mobile"), (2, false, ""), (3, true, "mobile")] {
        mobile.update(user, EngagementEvent { clicked, channel });
    }

    let web_bytes = web.compact(true).serialize();
    let mobile_bytes = mobile.compact(true).serialize();
    let standalone = CompactTupleSketch::<UserEngagement>::deserialize(&web_bytes)?;
    assert_eq!(standalone.estimate(), 2.0);

    let framed_buf = [web_bytes, mobile_bytes].concat();
    let (web_batch, rest) = CompactTupleSketch::<UserEngagement>::deserialize_frame(&framed_buf)?;
    let (mobile_batch, rest) = CompactTupleSketch::<UserEngagement>::deserialize_frame(rest)?;
    assert!(rest.is_empty());

    let mut union = TupleUnionBuilder::new(EngagementPolicy).build()?;
    union.update(&web_batch)?;
    union.update(&mobile_batch)?;
    let merged = union.to_sketch(true);
    let mut impressions = 0;
    let mut clicks = 0;
    for entry in merged.iter() {
        impressions += entry.summary().impressions;
        clicks += entry.summary().clicks;
    }
    println!(
        "Distinct users: {}, impressions: {impressions}, clicks: {clicks}",
        merged.estimate()
    );
    for entry in merged.iter().take(3) {
        println!("  user hash {}: {:?}", entry.hash(), entry.summary());
    }
    assert_eq!(merged.estimate(), 3.0);
    assert_eq!((impressions, clicks), (6, 3));
    assert!(merged.iter().any(|entry| {
        let summary = entry.summary();
        summary.impressions == 4 && summary.clicks == 2 && summary.last_channel == "mobile"
    }));
    Ok(())
}
