---
layout: default
title: Probenecid
parent: Moderate Evidence (L3-L4)
nav_order: 384
evidence_level: L4
indication_count: 3
last_modified_at: 2026-11-24
description: "Probenecid: predicted new indication hypouricemia, renal (evidence level L4). Approved use: Gout"
monitor_inn: "PROBENECID"
predicted_indications: ["hypouricemia, renal", "Lesch-Nyhan syndrome", "hypoxanthine guanine phosphoribosyltransferase partial deficiency"]
---

# Probenecid
{: .fs-9 }

Evidence Level: **L4** | Predicted Indications: **3** 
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

## Probenecid: From Gout to hypouricemia, renal
{: .text-alpha }

## One-Sentence Summary

Probenecid is a uricosuric drug originally used to treat gout and hyperuricemia.
The TxGNN model predicts it may be effective for **renal hypouricemia**, but the data compiled for this report show **0 clinical trials** and **20 publications** that describe the disease only. None of them shows probenecid being used as a treatment.
The mechanism also points the wrong way: probenecid would likely worsen this condition rather than treat it.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Gout; hyperuricemia |
| Predicted New Indication | Renal hypouricemia |
| TxGNN Prediction Score | 0.9973 |
| Evidence Level | L4 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

*Note: the original indications above are not taken from approved labelling.*

<!-- review:begin nz-lic-20261106-probenecid-1 -->

> **Review correction (2026-11-06)**: Originally stated: "*Note: the New Zealand license record has no approved indication text, so the original indications above are not taken from approved labelling.*" Removed: it conflicted with the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-probenecid-1 -->

---

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for probenecid: "Probenecid is a uricosuric and renal tubular blocking agent." ([DailyMed: probenecid prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=65b4888c-d49a-433f-9bfd-17880ae40069), label version 2026-11-06; accessed 2026-11-19.) Based on known information, probenecid is a uricosuric. It inhibits renal urate reabsorption through the URAT1 (SLC22A12) and OAT transporters, which lowers serum uric acid. That is why it works in gout.

The predicted indication, however, is hard to justify. Renal hypouricemia is caused mainly by loss-of-function variants in URAT1 or GLUT9. These variants already cause excessive urinary urate excretion and low serum urate. Additional uricosuric action from probenecid would be expected to **worsen** the underlying defect. It could increase the risk of exercise-induced acute kidney injury and urolithiasis.

The high TxGNN score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. In the literature, probenecid appears only as a **diagnostic probe** of tubular urate handling. Several case reports describe patients whose urate excretion barely responded to it. No publication reports it as a treatment.

Two lower-ranked predictions were also reviewed: Lesch-Nyhan syndrome (score 0.9939) and partial HPRT deficiency (score 0.9937). Both are purine-overproduction disorders. Probenecid could plausibly lower serum urate there, but it would raise the urinary urate load and the risk of stones and urate nephropathy. Xanthine oxidase inhibitors such as allopurinol remain the preferred approach. For Lesch-Nyhan syndrome, lowering urate would also not address the neurobehavioral manifestations. Neither prediction has clinical trials or supporting clinical literature.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Of the 20 publications retrieved, the following are the most relevant. All are reviews, observational studies or case reports, and none tests probenecid as a therapy.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [31650389](https://pubmed.ncbi.nlm.nih.gov/31650389/) | 2020 | Review | Clin Rheumatol | Update on hypouricemia (serum urate < 2 mg/dL) for rheumatologists, covering its causes |
| [16678460](https://pubmed.ncbi.nlm.nih.gov/16678460/) | 2006 | Review | Mol Genet Metab | Hereditary renal hypouricemia is mostly caused by loss-of-function mutations in SLC22A12 (URAT1) |
| [14694169](https://pubmed.ncbi.nlm.nih.gov/14694169/) | 2004 | Cohort | J Am Soc Nephrol | Clinical and genetic analysis of 32 Japanese patients with renal hypouricemia; effect of the URAT1 gene on urate excretion |
| [7771493](https://pubmed.ncbi.nlm.nih.gov/7771493/) | 1995 | Review/Case report | Am J Kidney Dis | Exercise-induced acute renal failure in renal hypouricemia, with a literature review |
| [854144](https://pubmed.ncbi.nlm.nih.gov/854144/) | 1977 | Case report | Nephron | Familial hypouricemia with a blunted uric acid response to probenecid and pyrazinamide, indicating a tubular reabsorption defect |
| [8341392](https://pubmed.ncbi.nlm.nih.gov/8341392/) | 1993 | Case report | Nephron | Novel type of renal hypouricemia with no urate response to probenecid or pyrazinamide |
| [8533596](https://pubmed.ncbi.nlm.nih.gov/8533596/) | 1995 | Case report | Acta Paediatr Jpn | Acute renal failure after exercise in a child; probenecid and pyrazinamide tests showed a total defect of uric acid reabsorption |
| [2709741](https://pubmed.ncbi.nlm.nih.gov/2709741/) | 1989 | Case report | Klin Wochenschr | Acute renal failure from uric acid nephropathy; urate excretion was enhanced by probenecid, used as a diagnostic test |
| [14747372](https://pubmed.ncbi.nlm.nih.gov/14747372/) | 2004 | Basic research | J Am Soc Nephrol | Function and localization of URAT1 in mouse kidney |
| [24078686](https://pubmed.ncbi.nlm.nih.gov/24078686/) | 2013 | Computational study | Bioinformatics | Fuzzy optimization method to detect enzyme targets in uric acid metabolism (retrieved for Lesch-Nyhan syndrome) |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2012499 | Probenecid-AFT | Probenecid | Tab 500 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-lsmpc-20261225-probenecid-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Probenecid-AFT, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Gout
> For the treatment of hyperuricaemia in all stages of gout and gouty arthritis except a presenting acute attack.

Source: [Probenecid-AFT — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/aft-Probenecidtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2012499; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-probenecid-1 -->

## Safety Considerations

- **Conditions flagged as contraindications** (not package insert text): liver failure, kidney disease and impaired renal function, blood disorders (thrombocytopenia, leukopenia, agranulocytosis, neutropenia and congenital neutropenia syndromes), peptic ulcer disease, muscle disorders (myopathy, rhabdomyolysis, familial periodic paralysis), and diarrhoeal or colitis conditions (including *Clostridium difficile* colitis).
- **Drug interactions:** 71 interactions were identified. The main ones are:
  - **Major:** phenylbutyric acid and glycerol phenylbutyrate.
  - **Moderate:** acetylsalicylic acid (aspirin), and the sulfonylurea and glinide antidiabetics (chlorpropamide, glimepiride, glipizide, glyburide, tolazamide, tolbutamide, acetohexamide, repaglinide, nateglinide).
  - **Minor:** famotidine, amoxicillin, levofloxacin and eluxadoline.
- **Disease-specific concern:** in renal hypouricemia, further urate excretion could increase the risk of exercise-induced acute kidney injury and urolithiasis.

Please refer to the package insert for authoritative warnings and contraindications.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The TxGNN score is high, but there are no clinical trials and no literature showing a therapeutic benefit. The mechanism argues against benefit in renal hypouricemia, because probenecid would add to the urate loss that already defines the disease. The other two predictions (Lesch-Nyhan syndrome and partial HPRT deficiency) are no better supported, and xanthine oxidase inhibitors are the preferred treatment for both.

<!-- review:begin nz-lic-20261106-probenecid-2 -->

> **Review correction (2026-11-06)**: Originally stated: "The mechanism argues against benefit in renal hypouricemia, because probenecid would add to the urate loss that already defines the disease. The product is also no longer authorized in New Zealand." Removed: it conflicted with the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-probenecid-2 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications, which are the blocking data gap for safety screening
- Detailed mechanism of action data
- Direct evidence, from non-clinical or clinical studies, that probenecid has any therapeutic benefit in renal hypouricemia
- A risk assessment of nephrolithiasis and exercise-induced acute kidney injury in this population
- Confirmation of whether a currently authorized probenecid product exists in New Zealand

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "the New Zealand license record has no approved indication text, so" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "The product is also no longer authorized in New Zealand" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: probenecid prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=65b4888c-d49a-433f-9bfd-17880ae40069) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Probenecid-AFT added as a quotation | Added a sourced section | [Probenecid-AFT — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/aft-Probenecidtab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

