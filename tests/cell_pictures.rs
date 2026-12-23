// SPDX-License-Identifier: Apache-2.0

//! The picture an `IMAGE()` formula shows and a picture placed in a cell are
//! both found in their own cell.

use std::io::{Cursor, Write};

use calamine::Reader;
use grpc_calamine::WorkbookStore;
use grpc_calamine::proto::v1 as pb;

const RELATIONSHIPS: &str = "http://schemas.openxmlformats.org/package/2006/relationships";
const DOCUMENT: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
const MAIN: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";

/// A relationships part with one relationship of `kind` to `target`.
fn rels(kind: &str, target: &str) -> String {
    format!(
        r#"<Relationships xmlns="{RELATIONSHIPS}"><Relationship Id="rId1" Type="{DOCUMENT}/{kind}" Target="{target}"/></Relationships>"#
    )
}

/// A1 shows an `IMAGE()` and B2 holds a placed picture. Each is the first of
/// its own list, so only the kind of the value tells them apart. The metadata
/// says which value a cell has, in another order than that of the cells.
fn workbook() -> Vec<u8> {
    let parts = [
        ("_rels/.rels", rels("officeDocument", "xl/workbook.xml")),
        (
            "xl/workbook.xml",
            format!(
                r#"<workbook xmlns="{MAIN}" xmlns:r="{DOCUMENT}"><sheets><sheet name="S" sheetId="1" r:id="rId1"/></sheets></workbook>"#
            ),
        ),
        ("xl/_rels/workbook.xml.rels", rels("worksheet", "worksheets/sheet1.xml")),
        (
            "xl/worksheets/sheet1.xml",
            format!(
                r##"<worksheet xmlns="{MAIN}"><sheetData><row r="1"><c r="A1" t="e" vm="1"><f>_xlfn.IMAGE("https://example.com/shown.png")</f><v>#VALUE!</v></c></row><row r="2"><c r="B2" t="e" vm="2"><v>#VALUE!</v></c></row></sheetData></worksheet>"##
            ),
        ),
        (
            "xl/metadata.xml",
            format!(
                r#"<metadata xmlns="{MAIN}" xmlns:xlrd="http://schemas.microsoft.com/office/spreadsheetml/2017/richdata"><metadataTypes count="1"><metadataType name="XLRICHVALUE" minSupportedVersion="120000"/></metadataTypes><futureMetadata name="XLRICHVALUE" count="2"><bk><extLst><ext uri="{{3e2802c4-a4d2-4d8b-9148-e3be6c30e623}}"><xlrd:rvb i="1"/></ext></extLst></bk><bk><extLst><ext uri="{{3e2802c4-a4d2-4d8b-9148-e3be6c30e623}}"><xlrd:rvb i="0"/></ext></extLst></bk></futureMetadata><valueMetadata count="2"><bk><rc t="1" v="0"/></bk><bk><rc t="1" v="1"/></bk></valueMetadata></metadata>"#
            ),
        ),
        (
            "xl/richData/rdrichvaluestructure.xml",
            r#"<rvStructures><s t="_localImage"><k n="_rvRel:LocalImageIdentifier" t="i"/><k n="CalcOrigin" t="i"/></s><s t="_webimage"><k n="WebImageIdentifier" t="i"/><k n="CalcOrigin" t="i"/></s></rvStructures>"#
                .to_string(),
        ),
        (
            "xl/richData/rdrichvalue.xml",
            r#"<rvData><rv s="0"><v>0</v><v>5</v></rv><rv s="1"><v>0</v><v>1</v></rv></rvData>"#
                .to_string(),
        ),
        (
            "xl/richData/richValueRel.xml",
            format!(r#"<richValueRels xmlns:r="{DOCUMENT}"><rel r:id="rId1"/></richValueRels>"#),
        ),
        ("xl/richData/_rels/richValueRel.xml.rels", rels("image", "../media/placed.png")),
        (
            "xl/richData/rdRichValueWebImage.xml",
            format!(
                r#"<webImagesSrd xmlns:r="{DOCUMENT}"><webImageSrd><blip r:id="rId1"/></webImageSrd></webImagesSrd>"#
            ),
        ),
        ("xl/richData/_rels/rdRichValueWebImage.xml.rels", rels("image", "../media/shown.png")),
        ("xl/media/placed.png", "placed".to_string()),
        ("xl/media/shown.png", "shown".to_string()),
    ];
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for (name, body) in parts {
        zip.start_file(name, zip::write::SimpleFileOptions::default())
            .expect("start part");
        zip.write_all(body.as_bytes()).expect("write part");
    }
    zip.finish().expect("finish package").into_inner()
}

#[test]
fn pictures_of_both_kinds_are_in_their_own_cells() {
    let store = WorkbookStore::default();
    let (_id, entry) = store
        .open(workbook(), pb::WorkbookFormat::Unspecified, None)
        .expect("the workbook opens");
    let reader = entry.reader().expect("reader");
    let mut pictures: Vec<_> = reader
        .pictures_iter()
        .map(|picture| {
            let image = String::from_utf8(picture.data.to_vec()).expect("a test image is text");
            (
                picture.sheet_name.to_string(),
                picture.row,
                picture.col,
                image,
            )
        })
        .collect();
    pictures.sort();
    let expected = [(0, 0, "shown"), (1, 1, "placed")];
    assert_eq!(
        pictures,
        expected.map(|(row, col, image)| ("S".to_string(), row, col, image.to_string()))
    );
}
