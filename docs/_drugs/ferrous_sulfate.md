---
layout: default
title: Ferrous Sulfate
parent: Model Prediction Only (L5)
nav_order: 226
evidence_level: L5
indication_count: 4
drugbank_id: DB13257
monitor_inn: "Ferrous sulfate anhydrous"
predicted_indications: ["vitamin B12- and folate-independent constitutional megaloblastic anemia", "Plummer-Vinson syndrome", "biotin metabolic disease", "non-syndromic esophageal malformation"]
last_modified_at: 2026-12-22
description: "Ferrous Sulfate: predicted new indication Vitamin B12- and folate-independent constitutional megaloblastic anemia (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Ferrous Sulfate
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **4** 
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

## Ferrous Sulfate: Vitamin B12- and folate-independent constitutional megaloblastic anemia
{: .text-alpha }

## One-Sentence Summary

Ferrous sulfate is an oral iron supplement.
The TxGNN model predicts it may be effective for **vitamin B12- and folate-independent constitutional megaloblastic anemia**,
but **no clinical trials** and **no publications** currently support this direction, and there is no plausible direct mechanism.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Vitamin B12- and folate-independent constitutional megaloblastic anemia |
| TxGNN Prediction Score | 0.9978 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Number of Authorizations | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

On current information, this prediction is not well supported.

Detailed mechanism of action data is not available in the data compiled for this report. Based on general pharmacology, ferrous sulfate supplies iron, which the body needs mainly to make haemoglobin.

Megaloblastic anaemia is a different problem: it reflects impaired DNA synthesis in developing blood cells. Iron supplementation does not correct this, even though both involve anaemia. A high model score may reflect the closeness of anaemia-related disease terms rather than a real treatment effect. Giving iron to someone who is not iron deficient could also lead to unnecessary iron accumulation.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2664429 | Ferro-Liquid | Ferrous sulfate | Oral liq 30 mg (6 mg elemental) per 1 ml | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on the model score alone (L5), with no trials or publications, and iron is not expected to correct the underlying defect in this anaemia.

**Other predictions for this drug** (all L5, with no trials or publications in the data compiled for this report):

| Predicted Indication | TxGNN Score | Assessment |
|------|------|------|
| Plummer-Vinson syndrome | 0.9977 | **Research question.** The syndrome is defined by difficulty swallowing, iron-deficiency anaemia and oesophageal webs. Based on background knowledge, replacing iron addresses the underlying deficiency and can improve swallowing, although some webs also need endoscopic dilation. This may reflect established iron replacement more than a new use. |
| biotin metabolic disease | 0.9951 | **Hold.** Iron is not known to correct defects in biotin recycling or biotin-dependent enzymes. |
| non-syndromic esophageal malformation | 0.9949 | **Hold.** These are congenital structural anomalies that iron cannot correct. |

**To proceed, the following is needed:**
- A literature search on iron therapy in Plummer-Vinson syndrome, which is the most plausible of the four predictions
- The Medsafe package insert, to review warnings and contraindications (required before any safety screening)
- Detailed mechanism of action data (for example, from DrugBank)
- For the main prediction, a credible biological rationale or preclinical finding before any further evaluation
## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

