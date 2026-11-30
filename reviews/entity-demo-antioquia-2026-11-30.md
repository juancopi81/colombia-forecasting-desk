# Department of Antioquia (demo)

Demo organization. Window: 2024-11-30 through 2026-11-30; fetched 2026-11-30 at 15:37 +0000.

Each SECOP dataset is reported separately. Money totals refer to reported rows; displayed amounts are rounded.

## SECOP II contracts

2,608 distinct contracts, 2,608 rows. Reported value sum: COP 7.65 trillion; middle reported contract value: COP 199.65 million; largest: COP 802.94 billion.
[Official aggregate](https://www.datos.gov.co/resource/jbjy-vk9h.json?%24select=count%28%2A%29+as+records%2Ccount%28distinct+id_contrato%29+as+contracts%2Ccount%28valor_del_contrato%29+as+valued_records%2Csum%28valor_del_contrato%29+as+value_cop%2Cmax%28valor_del_contrato%29+as+max_value_cop&%24limit=500&%24where=fecha_de_firma+%3E%3D+%272024-11-30T00%3A00%3A00%27+and+fecha_de_firma+%3C+%272026-12-01T00%3A00%3A00%27+and+%28nit_entidad+in+%28890900286%2C8909002860%29%29)
Cédulas and unknown document types are aggregated without names or identifiers.

## SECOP I contracts

41 distinct contracts, 82 rows. Reported value sum: COP 507.28 billion; middle reported contract value: COP 1.21 billion; largest: COP 153.98 billion.
[Official aggregate](https://www.datos.gov.co/resource/f789-7hwg.json?%24select=count%28%2A%29+as+records%2Ccount%28distinct+uid%29+as+contracts%2Ccount%28cuantia_contrato%29+as+valued_records%2Csum%28cuantia_contrato%29+as+value_cop%2Cmax%28cuantia_contrato%29+as+max_value_cop&%24limit=500&%24where=fecha_de_firma_del_contrato+%3E%3D+%272024-11-30T00%3A00%3A00%27+and+fecha_de_firma_del_contrato+%3C+%272026-12-01T00%3A00%3A00%27+and+%28nit_de_la_entidad+in+%28%27890900286%27%2C%278909002860%27%2C%27890900286-0%27%2C%27890.900.286-0%27%29%29)
Cédulas and unknown document types are aggregated without names or identifiers.

## SECOP II contract additions

611 addition events linked to 500 captured contract IDs. Complete linkage: no. This dataset contains no monetary amounts.

## Recorded sanctions

Recorded sanctions in the publication window: 0. Missing records do not establish a clean history.

## Patterns worth a look

- RENTING DE ANTIOQUIA received 47 direct-award contracts, 2.1% of Department of Antioquia (demo)'s 2,252 direct awards recorded in SECOP II contracts during the window. Direct contracting is legal for many contract types; this is a prompt for review, not a claim of wrongdoing. Shares include all the buyer's direct awards; only organizational suppliers are named. Names are as reported in the official records.
  [Official query 1](https://www.datos.gov.co/resource/jbjy-vk9h.json?%24select=documento_proveedor+as+organization_id%2Cmin%28proveedor_adjudicado%29+as+organization_name%2Ccount%28distinct+id_contrato%29+as+contracts&%24limit=500&%24where=%28%28fecha_de_firma+%3E%3D+%272024-11-30T00%3A00%3A00%27+and+fecha_de_firma+%3C+%272026-12-01T00%3A00%3A00%27+and+%28nit_entidad+in+%28890900286%2C8909002860%29%29%29+and+upper%28modalidad_de_contratacion%29+like+%27%25DIRECTA%25%27%29+and+upper%28tipodocproveedor%29+in+%28%27NIT%27%2C%27N.I.T.%27%29&%24group=documento_proveedor&%24order=contracts+DESC%2Corganization_id) · [Official query 2](https://www.datos.gov.co/resource/jbjy-vk9h.json?%24select=count%28distinct+id_contrato%29+as+contracts&%24limit=500&%24where=%28fecha_de_firma+%3E%3D+%272024-11-30T00%3A00%3A00%27+and+fecha_de_firma+%3C+%272026-12-01T00%3A00%3A00%27+and+%28nit_entidad+in+%28890900286%2C8909002860%29%29%29+and+upper%28modalidad_de_contratacion%29+like+%27%25DIRECTA%25%27)
- UNIVERSIDAD DE ANTIOQUIA received 25 direct-award contracts, 1.1% of Department of Antioquia (demo)'s 2,252 direct awards recorded in SECOP II contracts during the window. Direct contracting is legal for many contract types; this is a prompt for review, not a claim of wrongdoing. Shares include all the buyer's direct awards; only organizational suppliers are named. Names are as reported in the official records.
  [Official query 1](https://www.datos.gov.co/resource/jbjy-vk9h.json?%24select=documento_proveedor+as+organization_id%2Cmin%28proveedor_adjudicado%29+as+organization_name%2Ccount%28distinct+id_contrato%29+as+contracts&%24limit=500&%24where=%28%28fecha_de_firma+%3E%3D+%272024-11-30T00%3A00%3A00%27+and+fecha_de_firma+%3C+%272026-12-01T00%3A00%3A00%27+and+%28nit_entidad+in+%28890900286%2C8909002860%29%29%29+and+upper%28modalidad_de_contratacion%29+like+%27%25DIRECTA%25%27%29+and+upper%28tipodocproveedor%29+in+%28%27NIT%27%2C%27N.I.T.%27%29&%24group=documento_proveedor&%24order=contracts+DESC%2Corganization_id) · [Official query 2](https://www.datos.gov.co/resource/jbjy-vk9h.json?%24select=count%28distinct+id_contrato%29+as+contracts&%24limit=500&%24where=%28fecha_de_firma+%3E%3D+%272024-11-30T00%3A00%3A00%27+and+fecha_de_firma+%3C+%272026-12-01T00%3A00%3A00%27+and+%28nit_entidad+in+%28890900286%2C8909002860%29%29%29+and+upper%28modalidad_de_contratacion%29+like+%27%25DIRECTA%25%27)
- CORPORACIÓN INTERUNIVERSITARIA DE SERVICIOS- CIS PROVEEDOR received 22 direct-award contracts, 1.0% of Department of Antioquia (demo)'s 2,252 direct awards recorded in SECOP II contracts during the window. Direct contracting is legal for many contract types; this is a prompt for review, not a claim of wrongdoing. Shares include all the buyer's direct awards; only organizational suppliers are named. Names are as reported in the official records.
  [Official query 1](https://www.datos.gov.co/resource/jbjy-vk9h.json?%24select=documento_proveedor+as+organization_id%2Cmin%28proveedor_adjudicado%29+as+organization_name%2Ccount%28distinct+id_contrato%29+as+contracts&%24limit=500&%24where=%28%28fecha_de_firma+%3E%3D+%272024-11-30T00%3A00%3A00%27+and+fecha_de_firma+%3C+%272026-12-01T00%3A00%3A00%27+and+%28nit_entidad+in+%28890900286%2C8909002860%29%29%29+and+upper%28modalidad_de_contratacion%29+like+%27%25DIRECTA%25%27%29+and+upper%28tipodocproveedor%29+in+%28%27NIT%27%2C%27N.I.T.%27%29&%24group=documento_proveedor&%24order=contracts+DESC%2Corganization_id) · [Official query 2](https://www.datos.gov.co/resource/jbjy-vk9h.json?%24select=count%28distinct+id_contrato%29+as+contracts&%24limit=500&%24where=%28fecha_de_firma+%3E%3D+%272024-11-30T00%3A00%3A00%27+and+fecha_de_firma+%3C+%272026-12-01T00%3A00%3A00%27+and+%28nit_entidad+in+%28890900286%2C8909002860%29%29%29+and+upper%28modalidad_de_contratacion%29+like+%27%25DIRECTA%25%27)
- VALOR+ S.A.S-PROVEEDOR received 21 direct-award contracts, 0.9% of Department of Antioquia (demo)'s 2,252 direct awards recorded in SECOP II contracts during the window. Direct contracting is legal for many contract types; this is a prompt for review, not a claim of wrongdoing. Shares include all the buyer's direct awards; only organizational suppliers are named. Names are as reported in the official records.
  [Official query 1](https://www.datos.gov.co/resource/jbjy-vk9h.json?%24select=documento_proveedor+as+organization_id%2Cmin%28proveedor_adjudicado%29+as+organization_name%2Ccount%28distinct+id_contrato%29+as+contracts&%24limit=500&%24where=%28%28fecha_de_firma+%3E%3D+%272024-11-30T00%3A00%3A00%27+and+fecha_de_firma+%3C+%272026-12-01T00%3A00%3A00%27+and+%28nit_entidad+in+%28890900286%2C8909002860%29%29%29+and+upper%28modalidad_de_contratacion%29+like+%27%25DIRECTA%25%27%29+and+upper%28tipodocproveedor%29+in+%28%27NIT%27%2C%27N.I.T.%27%29&%24group=documento_proveedor&%24order=contracts+DESC%2Corganization_id) · [Official query 2](https://www.datos.gov.co/resource/jbjy-vk9h.json?%24select=count%28distinct+id_contrato%29+as+contracts&%24limit=500&%24where=%28fecha_de_firma+%3E%3D+%272024-11-30T00%3A00%3A00%27+and+fecha_de_firma+%3C+%272026-12-01T00%3A00%3A00%27+and+%28nit_entidad+in+%28890900286%2C8909002860%29%29%29+and+upper%28modalidad_de_contratacion%29+like+%27%25DIRECTA%25%27)
- EMPRESA DE PARQUES Y EVENTOS DE ANTIOQUIA - ACTIVA received 18 direct-award contracts, 0.8% of Department of Antioquia (demo)'s 2,252 direct awards recorded in SECOP II contracts during the window. Direct contracting is legal for many contract types; this is a prompt for review, not a claim of wrongdoing. Shares include all the buyer's direct awards; only organizational suppliers are named. Names are as reported in the official records.
  [Official query 1](https://www.datos.gov.co/resource/jbjy-vk9h.json?%24select=documento_proveedor+as+organization_id%2Cmin%28proveedor_adjudicado%29+as+organization_name%2Ccount%28distinct+id_contrato%29+as+contracts&%24limit=500&%24where=%28%28fecha_de_firma+%3E%3D+%272024-11-30T00%3A00%3A00%27+and+fecha_de_firma+%3C+%272026-12-01T00%3A00%3A00%27+and+%28nit_entidad+in+%28890900286%2C8909002860%29%29%29+and+upper%28modalidad_de_contratacion%29+like+%27%25DIRECTA%25%27%29+and+upper%28tipodocproveedor%29+in+%28%27NIT%27%2C%27N.I.T.%27%29&%24group=documento_proveedor&%24order=contracts+DESC%2Corganization_id) · [Official query 2](https://www.datos.gov.co/resource/jbjy-vk9h.json?%24select=count%28distinct+id_contrato%29+as+contracts&%24limit=500&%24where=%28fecha_de_firma+%3E%3D+%272024-11-30T00%3A00%3A00%27+and+fecha_de_firma+%3C+%272026-12-01T00%3A00%3A00%27+and+%28nit_entidad+in+%28890900286%2C8909002860%29%29%29+and+upper%28modalidad_de_contratacion%29+like+%27%25DIRECTA%25%27)

## Coverage and caveats

- Direct contracting is legal for many contract types; this is a prompt for review, not a claim of wrongdoing.
- SECOP I and II are separate reported datasets; their totals are not combined or presumed mutually deduplicated.
- Only recorded contract signature dates define the window; upload dates are not substituted for signatures.
- Current open-data snapshots may revise historical records; this is not an archived historical-vintage estimate.
- SECOP II contracts organization suppliers: group limit 500 reached; unreturned groups are unknown
- SECOP II contracts supplier groups: ambiguous organization ID omitted; no check-digit split was guessed
- SECOP II contracts supplier groups: potential base/check-digit aliases for organization 890983740 withheld from screening; distinct-contract overlap is unknown
- SECOP II contracts supplier groups: potential base/check-digit aliases for organization 811025289 withheld from screening; distinct-contract overlap is unknown
- SECOP II contracts supplier groups: potential base/check-digit aliases for organization 830034233 withheld from screening; distinct-contract overlap is unknown
- SECOP II contracts direct-award groups: ambiguous organization ID omitted; no check-digit split was guessed
- SECOP II contracts direct-award groups: potential base/check-digit aliases for organization 890983740 withheld from screening; distinct-contract overlap is unknown
- SECOP II contracts direct-award groups: potential base/check-digit aliases for organization 811025289 withheld from screening; distinct-contract overlap is unknown
- SECOP II contracts direct-award groups: potential base/check-digit aliases for organization 830034233 withheld from screening; distinct-contract overlap is unknown
- SECOP I contracts totals: row count differs from distinct contract count; value sums are reported-row sums, not deduplicated contract values
- SECOP I: 7 records uploaded in the window have no signature date; they are excluded from dated totals and cannot establish contract timing
- SECOP II linked contract IDs: group limit 500 reached; unreturned groups are unknown
- 1 additional coverage notes are retained in the local history cache.
