---
layout: default
title: Allopurinol
parent: Model Prediction Only (L5)
nav_order: 29
evidence_level: L5
indication_count: 10
monitor_inn: "ALLOPURINOL"
predicted_indications: ["hepatic porphyria", "early-onset familial noncirrhotic portal hypertension", "primitive portal vein thrombosis", "idiopathic copper-associated cirrhosis", "hepatoportal sclerosis", "hepatopulmonary syndrome", "disorder of phenylalanine metabolism", "immune-mediated necrotizing myopathy", "antisynthetase syndrome", "inflammatory myopathy with abundant macrophages"]
last_modified_at: 2026-11-19
description: "Allopurinol: predicted new indication hepatic porphyria (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Allopurinol
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Allopurinol: Xanthine oxidase inhibitor → hepatic porphyria
{: .text-alpha }

## One-Sentence Summary

Allopurinol is a xanthine oxidase inhibitor. The TxGNN model predicts it may be relevant to **hepatic porphyria**, but the supporting evidence is thin: **no clinical trials** and **2 publications** (one hypothesis paper and one rat study), neither of which tests allopurinol in patients with this disease.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | hepatic porphyria |
| TxGNN Prediction Score | 0.9995 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for allopurinol: "Allopurinol is a structural analogue of the natural purine base, hypoxanthine. Allopurinol and its oxypurinol metabolite inhibitor xanthine oxidase, the enzyme responsible for the conversion of hypoxanthine to xanthine and of xanthine to uric acid, the end product of purine metabolism in humans." ([DailyMed: Aloprim (allopurinol) prescribing information, Mylan Institutional LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=10cc918f-aa44-415b-932d-2404695ac449), label version 2022-02-18; accessed 2026-11-19.) Allopurinol is generally known as an inhibitor of xanthine oxidase, the enzyme that produces uric acid. How this would apply to hepatic porphyria is not established by the data compiled for this report.

The retrieved papers point to a possible, but indirect, link through heme metabolism. A 2019 hypothesis paper discusses targeting 5-aminolevulinate synthase, the rate-limiting enzyme of heme biosynthesis, as a way to treat acute hepatic porphyrias. A 1992 rat study examined how another drug (carbamazepine) worsens porphyria by affecting hepatic heme. Neither paper tests allopurinol as a treatment for this condition.

Older preclinical work suggests allopurinol can affect hepatic heme handling. This could be harmful in porphyria rather than helpful, so the direction of effect is unresolved. The prediction should be seen as a model-generated hypothesis only.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [31443750](https://pubmed.ncbi.nlm.nih.gov/31443750/) | 2019 | Review (hypothesis) | Medical Hypotheses | Proposes metabolic targeting of 5-aminolevulinate synthase, via tryptophan or inhibition of heme use by tryptophan 2,3-dioxygenase, as therapy for acute hepatic porphyrias; does not study allopurinol directly |
| [1567472](https://pubmed.ncbi.nlm.nih.gov/1567472/) | 1992 | Preclinical (animal) | Biochemical Pharmacology | Acute carbamazepine dosing altered heme metabolism in rat liver, relevant to how drugs exacerbate hepatic porphyrias |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2666855 | Ipca-Allopurinol | Allopurinol | Tab 100 mg | Yes |
| 2666863 | Ipca-Allopurinol | Allopurinol | Tab 300 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-allopurinol-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for allopurinol (listed in the United States as allopurinol sodium). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "The steady-state allopurinol volume of distribution (mean ± S.D.) is approximately 0.87 ± 0.13 L/Kg following intravenous adminstration." |
| Elimination | "The half-life (mean ± S.D.) of allopurinol and oxypurinol are approximately 1.21 ± 0.33 and 23.5 ± 4.5 hours following intravenous administration, respectively. The net renal clearance of oxypurinol about 30 mL/min." |
| Metabolism | "Allopurinol is a weak CYP1A2 inhibitor. Allopurinol is rapidly eliminated from the systemic circulation primarily via oxidative metabolism to oxypurinol." |
| Excretion | "Approximately 12% of an allopurinol intravenous dose was excreted unchanged, 76% excreted as oxypurinol, and the remaining dose excreted as riboside conjugates in the urine. Oxypurinol was primarily eliminated unchanged in urine by glomerular filtration and tubular reabsorption." |

Source: [DailyMed: allopurinol sodium prescribing information, Hikma Pharmaceuticals USA Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9ae58f3c-dbf9-4c10-9b79-233b10e0e9f1), label version 2022-03-01; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-allopurinol-1 -->

<!-- review:begin nz-lsmpc-20261225-allopurinol-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Ipca-Allopurinol, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> • Allopurinol is mainly used in the management of primary gout or secondary hyperuricaemia associated with chronic gout.
> It is not, however, used to treat an acute attack of gout as it has no analgesic, anti-inflammatory or uricosuric activity and may prolong the attack.

Source: [Ipca-Allopurinol — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/I/IpcaAllopurinoltab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2666855; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-allopurinol-1 -->

## Safety Considerations

- **Drug Interactions**: The interaction screen returned 100 recorded interactions. Those listed in the data include moderate-level interactions with aluminium hydroxide, attapulgite, kaolin, magaldrate and sucralfate (mostly antacids and adsorbent or protective agents), and minor-level interactions with amoxicillin and chlorpropamide. Other listed pairs (for example metformin, omeprazole, pantoprazole, doxycycline, morphine) have an unrated severity.

For warnings and contraindications, please refer to the package insert.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high, but no clinical trial or study directly tests allopurinol in hepatic porphyria. The only related literature is a hypothesis paper and an animal study on other drugs. Allopurinol's effect on heme metabolism could also be harmful in this disease.

**To proceed, the following is needed:**
- Mechanism of action data for allopurinol
- Package insert warnings and contraindications, in particular for patients with liver disease
- Preclinical or clinical data showing the direction of allopurinol's effect on heme biosynthesis in porphyria
- A safety assessment of the drug interactions listed above

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Aloprim (allopurinol) prescribing information, Mylan Institutional LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=10cc918f-aa44-415b-932d-2404695ac449) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: allopurinol sodium prescribing information, Hikma Pharmaceuticals USA Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9ae58f3c-dbf9-4c10-9b79-233b10e0e9f1) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Ipca-Allopurinol added as a quotation | Added a sourced section | [Ipca-Allopurinol — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/I/IpcaAllopurinoltab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

