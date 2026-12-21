# Research MCP changelog

## 1.2.0

- Use compare_tracts to trace splits and merges across the 2000, 2010 and 2020 Census editions. Install USA geometry with tract relationships to use this tool. Other data queries work without that upgrade.
- Review linked groups and cross-county changes before comparing observations. The tool preserves published values and does not distribute them by area.
- Clarify Census coverage, income bounds and CEJST boundary vintages in data responses.

## 1.1.0

- Search pack metadata for text fields and historical profile headings.
- Read narratives and labels alongside numeric measures. Keep repeated rows in a stable order across pages.
- Preserve annual dates in cloud caches so exchange rates, trade and other yearly queries use the correct year.

## 1.0.5

- Use the local resource policy for installed datasets and preserve explicit query limits.

## 1.0.4 (baseline)

- Published baseline. Serves the research tools over local MCP from the data
  packs installed in the Launcher's data folder.
- Earlier releases did not carry governed patch notes.
