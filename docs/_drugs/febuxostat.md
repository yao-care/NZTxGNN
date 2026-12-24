---
layout: default
title: Febuxostat
parent: Moderate Evidence (L3-L4)
nav_order: 194
evidence_level: L4
indication_count: 3
last_modified_at: 2026-11-24
monitor_inn: "FEBUXOSTAT"
predicted_indications: ["hypouricemia, renal", "hypoxanthine guanine phosphoribosyltransferase partial deficiency", "Lesch-Nyhan syndrome"]
description: "Febuxostat: predicted new indication Hypouricemia, renal (evidence level L4). In New Zealand: 2 Pharmac Schedule items"
---

# Febuxostat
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

## Febuxostat: Hypouricemia, renal
{: .text-alpha }

## One-Sentence Summary

Febuxostat is a xanthine oxidase inhibitor originally used to treat hyperuricemia.
The TxGNN model predicts it may be effective for **renal hypouricemia**, but the supporting evidence is thin: **1 clinical trial** of uncertain relevance and **2 publications** (narrative review and case-level reports).
The mechanism also points in the opposite direction, because febuxostat lowers uric acid, which is already low in this condition.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Hypouricemia, renal |
| TxGNN Prediction Score | 0.9999 |
| Evidence Level | L4 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for febuxostat: "ULORIC, a xanthine oxidase inhibitor, achieves its therapeutic effect by decreasing serum uric acid. ULORIC is not expected to inhibit other enzymes involved in purine and pyrimidine synthesis and metabolism at therapeutic concentrations." ([DailyMed: Uloric (febuxostat) prescribing information, Takeda Pharmaceuticals America, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=54de10ef-fe5f-4930-b91d-6bbb04c664bd), label version 2025-12-24; accessed 2026-11-19.) Based on known pharmacology, febuxostat is a non-purine selective xanthine oxidase inhibitor that lowers serum uric acid, and its efficacy in hyperuricemia is established.

Renal hypouricemia is characterised by already low serum urate, typically from loss-of-function of urate transporters such as URAT1 or GLUT9. Further urate lowering is therefore mechanistically counterproductive, and the high TxGNN score probably reflects network proximity through urate-pathway genes rather than a true therapeutic fit. The direction of effect needs careful review.

There is one indirect and hypothetical link. A 2023 report describes a young athlete with familial renal hypouricemia (URAT1 mutations) and recurrent exercise-induced acute kidney injury. Hydration alone did not prevent episodes, and a xanthine oxidoreductase inhibitor was considered as prophylaxis, possibly by reducing urinary uric acid load. This is a single-patient observation, not evidence of efficacy.

Two other predicted indications were also reviewed: partial HPRT deficiency (rank 2, Hold) and Lesch-Nyhan syndrome (rank 3, Research Question). In both, urate-lowering with a xanthine oxidase inhibitor is mechanistically plausible, similar to allopurinol, but they are supported only by case reports and case series.

---

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT04398251](https://clinicaltrials.gov/study/NCT04398251) | Phase 4 | Unknown | 100 | Prospective controlled study of how uric acid control affects stone recurrence and renal function in patients with calculi and hyperuricemia. The record is titled only with an institution name (Shanghai Xu-hui Central Hospital), and its link to renal hypouricemia is unconfirmed (relevance grade C). |

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [31650389](https://pubmed.ncbi.nlm.nih.gov/31650389/) | 2020 | Review | Clinical Rheumatology | Narrative review of hypouricemia (serum urate < 2 mg/dL) covering causes and clinical considerations for rheumatologists. |
| [36754409](https://pubmed.ncbi.nlm.nih.gov/36754409/) | 2023 | Case report | Internal Medicine (Tokyo) | A 16-year-old footballer with familial renal hypouricemia (URAT1 mutations) and recurrent exercise-induced acute kidney injury; hydration did not prevent episodes, and a xanthine oxidoreductase inhibitor was proposed as prophylaxis. |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2670364 | Febuxostat (Teva) | Febuxostat | Tab 120 mg | Yes |
| 2670356 | Febuxostat (Teva) | Febuxostat | Tab 80 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-febuxostat-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for febuxostat. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "The absorption of radiolabeled febuxostat following oral dose administration was estimated to be at least 49% (based on total radioactivity recovered in urine). Maximum plasma concentrations of febuxostat occurred between 1 and 1.5 hours postdose." |
| Distribution | "The mean apparent steady state volume of distribution (V ss /F) of febuxostat was approximately 50 L (CV ~40%). The plasma protein binding of febuxostat is approximately 99.2% (primarily to albumin), and is constant over the concentration range achieved with 40 mg and 80 mg doses." |
| Metabolism | "Febuxostat is extensively metabolized by both conjugation via uridine diphosphate glucuronosyltransferase (UGT) enzymes including UGT1A1, UGT1A3, UGT1A9, and UGT2B7 and oxidation via cytochrome P450 (CYP) enzymes including CYP1A2, 2C8 and 2C9 and non-P450 enzymes. The relative contribution of each enzyme isoform in the metabolism of febuxostat is not clear." |
| Elimination | "Febuxostat is eliminated by both hepatic and renal pathways. Following an 80 mg oral dose of 14 C-labeled febuxostat, approximately 49% of the dose was recovered in the urine as unchanged febuxostat (3%), the acyl glucuronide of the drug (30%), its known oxidative metabolites and their conjugates (13%), and other unknown metabolites (3%)." |

Source: [DailyMed: febuxostat prescribing information, Alembic Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9a87099f-d82d-42c7-872a-b87d3917e960), label version 2023-04-27; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-febuxostat-1 -->

## Safety Considerations

- **Knowledge-graph contraindication signals** (from drug-disease contraindication links, not label text): stroke, cerebrovascular disorder, cerebral infarction, myocardial infarction, coronary thrombosis, and hemoglobinopathy. Cardiovascular and cerebrovascular conditions deserve particular attention.
- **Drug Interactions**: 22 interactions were recorded. **Major** interactions are with azathioprine, mercaptopurine, leflunomide, and teriflunomide. Moderate interactions include methotrexate, theophylline, aminophylline, dyphylline, oxtriphylline, tioguanine, clofarabine, epirubicin, trabectedin, asparaginase, pegaspargase, brentuximab vedotin, naltrexone, and interferon beta-1a, beta-1b and peginterferon beta-1a.
- **Disease-specific risk**: in Lesch-Nyhan syndrome and related disorders, xanthine oxidase inhibition may raise xanthine and hypoxanthine excretion and risk xanthine stone formation, so monitoring is needed.

Please refer to the package insert for further safety information, as label warnings and contraindications were not available for this report.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The evidence is limited to a model prediction, one trial of unconfirmed relevance, and a narrative review plus a single case report. The mechanism (further urate lowering in a condition of already low urate) runs against the proposed use.

**To proceed, the following is needed:**
- Review of the direction of effect to determine whether febuxostat would help or harm in renal hypouricemia
- Verification of NCT04398251 (condition, intervention, design)
- Full-text review of the 2023 case report for dosing and outcomes
- Mechanism of action data
- Package insert warnings and contraindications (a blocking gap for safety screening)
- Clarification of route compatibility
- If a different candidate is preferred, a focused evaluation of partial HPRT deficiency or Lesch-Nyhan syndrome, where the mechanism fits better but evidence is limited to case reports

<!-- review:begin nz-lic-20261106-febuxostat-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the cancelled New Zealand regulatory status and route compatibility" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-febuxostat-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "the cancelled New Zealand regulatory status and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Uloric (febuxostat) prescribing information, Takeda Pharmaceuticals America, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=54de10ef-fe5f-4930-b91d-6bbb04c664bd) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: febuxostat prescribing information, Alembic Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9a87099f-d82d-42c7-872a-b87d3917e960) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

