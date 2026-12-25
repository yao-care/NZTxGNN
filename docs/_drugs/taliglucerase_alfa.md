---
layout: default
title: Taliglucerase Alfa
parent: Model Prediction Only (L5)
nav_order: 436
evidence_level: L5
indication_count: 5
last_modified_at: 2026-11-24
description: "Taliglucerase Alfa: predicted new indication Hurler syndrome (evidence level L5). Approved use: Gaucher disease"
monitor_inn: "TALIGLUCERASE ALFA"
predicted_indications: ["Hurler syndrome", "Scheie syndrome", "benign neoplasm of adrenal gland", "autosomal ichthyosis syndrome with fatal disease course", "cholesteryl ester storage disease"]
---

# Taliglucerase Alfa
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **5** 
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

## Taliglucerase Alfa: From Gaucher Disease to Hurler Syndrome
{: .text-alpha }

## One-Sentence Summary

Taliglucerase alfa is a recombinant glucocerebrosidase enzyme replacement therapy, originally used to treat Gaucher disease.
The TxGNN model predicts it may be effective for **Hurler syndrome**, but there are **0 clinical trials** and **0 publications** supporting this direction, so the prediction rests on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Gaucher disease |
| Predicted New Indication | Hurler syndrome |
| TxGNN Prediction Score | 0.9952 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for taliglucerase alfa: "Gaucher disease is an autosomal recessive disorder caused by mutations in the human glucocerebrosidase gene, which results in a reduced activity of the lysosomal enzyme glucocerebrosidase. Glucocerebrosidase catalyzes the conversion of the sphingolipid glucocerebroside into glucose and ceramide." ([DailyMed: Elelyso (taliglucerase alfa) prescribing information, Pfizer Laboratories Div Pfizer Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=fa3cbd5d-677c-4b19-9032-d9182cb69a83), label version 2025-12-29; accessed 2026-11-19.) Based on known information, taliglucerase alfa is a recombinant glucocerebrosidase (beta-glucosidase) that hydrolyses glucosylceramide, and its efficacy in Gaucher disease is established.

Hurler syndrome (MPS I) is caused by a deficiency of alpha-L-iduronidase, which leads to accumulation of glycosaminoglycans (dermatan sulfate and heparan sulfate). Both Gaucher disease and Hurler syndrome are lysosomal storage disorders, so the high score most likely reflects similarities the TxGNN model (deep learning) learned between related diseases, not biological evidence.

However, glucocerebrosidase does not break down the substrates that accumulate in MPS I, so there is no direct enzymatic rationale. Secondary glycolipid accumulation does occur in MPS, but this does not justify treatment with this enzyme. The link is a network-based prediction only.

Other predictions from the same model show a similar pattern:

| Predicted Indication | Score | Assessment |
|------|------|------|
| Scheie syndrome | 0.9929 | Attenuated MPS I; same substrate mismatch as Hurler syndrome |
| Benign neoplasm of adrenal gland | 0.9928 | No plausible mechanistic link; likely a TxGNN model (deep learning) artefact |
| Autosomal ichthyosis syndrome with fatal disease course | 0.9924 | Tenuous link through glucosylceramide metabolism in the skin barrier; IV enzyme does not reach the epidermis or cross the blood-brain barrier effectively |
| Cholesteryl ester storage disease | 0.9912 | Different enzyme deficiency (lysosomal acid lipase); a specific enzyme replacement is already the approved approach |

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2541106 | Elelyso | Taliglucerase alfa | Inj 200 unit vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-taliglucerase_alfa-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Elelyso, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> ELELYSO is indicated for long-term enzyme replacement therapy for adult and paediatric patients with a confirmed diagnosis of Type 1 Gaucher disease associated with at least one of the following: splenomegaly, hepatomegaly, anaemia, thrombocytopenia.

Source: [Elelyso — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/e/elelysoinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2541106; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-taliglucerase_alfa-1 -->

## Safety Considerations

Please refer to the package insert for safety information. No drug interaction records were found for this drug, and the data compiled for this report did not include warnings or contraindications from the New Zealand package insert.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has no supporting clinical or literature evidence (L5), and the proposed mechanism does not hold up: glucocerebrosidase does not act on the glycosaminoglycans that accumulate in Hurler syndrome.

<!-- review:begin nz-lic-20261031-taliglucerase_alfa-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The prediction has no supporting clinical or literature evidence (L5), and the proposed mechanism does not hold up: glucocerebrosidase does not act on the glycosaminoglycans that accumulate in Hurler syndrome. The only New Zealand licence is cancelled, and safety data are missing." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-taliglucerase_alfa-1 -->

**To proceed, the following is needed:**
- Mechanism of action data from DrugBank
- Package insert warnings and contraindications from Medsafe (currently a blocking gap for safety screening)
- Preclinical evidence showing that glucocerebrosidase has any effect on MPS I substrates or outcomes
- Consideration of established alternatives, since approved enzyme replacement therapies already exist for MPS I and for cholesteryl ester storage disease
- Clarification of the New Zealand supply status

<!-- review:begin nz-lic-20261106-taliglucerase_alfa-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the New Zealand supply status given the cancelled licence" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-taliglucerase_alfa-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The only New Zealand licence is cancelled, and safety data are missing" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "given the cancelled licence" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the source database" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Elelyso (taliglucerase alfa) prescribing information, Pfizer Laboratories Div Pfizer Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=fa3cbd5d-677c-4b19-9032-d9182cb69a83) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Elelyso added as a quotation | Added a sourced section | [Elelyso — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/e/elelysoinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

