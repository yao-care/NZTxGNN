---
layout: default
title: Clomifene Citrate
parent: Model Prediction Only (L5)
nav_order: 125
evidence_level: L5
indication_count: 9
drugbank_id: DB00882
monitor_inn: "Clomifene"
predicted_indications: ["46,XY disorder of sex development due to testicular steroidogenesis defect", "transverse vaginal septum", "longitudinal vaginal septum", "symptomatic form of fragile X syndrome in female carrier", "blepharophimosis-epicanthus inversus-ptosis", "blepharophimosis-epicanthus inversus-ptosis due to 3q23 rearrangement syndrome", "partial trisomy/tetrasomy of the short arm of chromosome 18", "partial trisomy/tetrasomy of the short arm of chromosome 5", "partial trisomy/tetrasomy of the short arm of chromosome 12"]
last_modified_at: 2026-12-22
description: "Clomifene Citrate: predicted new indication 46,XY disorder of sex development due to testicular steroidogenesis defect (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Clomifene Citrate
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **9** 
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

## Clomifene Citrate: 46,XY disorder of sex development due to testicular steroidogenesis defect
{: .text-alpha }

## One-Sentence Summary

Clomifene citrate is a selective estrogen receptor modulator that raises gonadotropin release by blocking estrogen feedback in the brain.
The TxGNN model predicts it may be relevant to **46,XY disorder of sex development due to testicular steroidogenesis defect**.
However, **no clinical trials and no publications** were retrieved for this prediction, so it rests on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | 46,XY disorder of sex development due to testicular steroidogenesis defect |
| TxGNN Prediction Score | 0.9990 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Number of Authorizations | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Clomifene blocks estrogen receptors in the hypothalamus. This removes the normal negative feedback and raises GnRH, LH and FSH. In theory, higher LH could stimulate any residual Leydig cell steroidogenesis in the testis.

The plausibility is limited, though. A primary testicular steroidogenesis defect is an enzymatic block downstream of the gonadotropin axis. More LH drive is therefore unlikely to correct it. According to the Clinical Pharmacology section of the US FDA-approved prescribing information for clomifene citrate: "Clomiphene citrate is capable of interacting with estrogen-receptor-containing tissues, including the hypothalamus, pituitary, ovary, endometrium, vagina, and cervix. It may compete with estrogen for estrogen-receptor-binding sites and may delay replenishment of intracellular estrogen receptors." ([DailyMed: Milophene (clomiphene citrate) prescribing information, Burel Pharmaceuticals, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b56131e5-efc7-43af-ac13-4a2ae918df4e), label version 2025-10-07; accessed 2026-12-21.)

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2502666 | Mylan Clomiphen | Clomifene citrate | Tab 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has only a model score, with no trials or publications on this disease. The proposed mechanism is weak because the defect lies downstream of the pathway clomifene acts on.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking data gap for safety screening)
- Mechanism-of-action data from DrugBank
- Any direct clinical or preclinical evidence in this condition
- Clinical expert review of whether stimulating LH could plausibly help in a steroidogenesis enzyme defect

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "The very high model score is not backed by any clinical or literature evidence, and detailed mechanism-of-action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Milophene (clomiphene citrate) prescribing information, Burel Pharmaceuticals, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b56131e5-efc7-43af-ac13-4a2ae918df4e) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

