---
layout: default
title: Cyclopentolate Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 143
evidence_level: L5
indication_count: 3
drugbank_id: DB00979
monitor_inn: "Cyclopentolate"
predicted_indications: ["cauda equina syndrome", "obsolete neurogenic bladder (disease)", "irritable bowel syndrome"]
last_modified_at: 2026-12-23
description: "Cyclopentolate Hydrochloride: predicted new indication Cauda equina syndrome (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Cyclopentolate Hydrochloride
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **3** 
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

## Cyclopentolate Hydrochloride: Cauda equina syndrome
{: .text-alpha }

## One-Sentence Summary

Cyclopentolate hydrochloride is a topical antimuscarinic (anticholinergic) eye drop.
The TxGNN model predicts it may be relevant to **cauda equina syndrome**,
but **no clinical trials and no publications** were found to support this direction.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Cauda equina syndrome |
| TxGNN Prediction Score | 0.9954 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of Authorizations | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for cyclopentolate hydrochloride: "This anticholinergic preparation blocks the responses of the sphincter muscle of the iris and the accommodative muscle of the ciliary body to cholinergic stimulation, producing pupillary dilation (mydriasis) and paralysis of accommodation (cycloplegia). It acts rapidly, but has a shorter duration than atropine." ([DailyMed: Cyclogyl (cyclopentolate hydrochloride) prescribing information, Alcon Laboratories, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1d008c76-7210-4ace-90fa-7cd22762e12e), label version 2024-06-25; accessed 2026-12-22.) Cyclopentolate is known as a muscarinic antagonist, a class that blocks acetylcholine receptors. In the eye, this produces pupil dilation and paralysis of accommodation.

Cauda equina syndrome is caused by compression of the lumbosacral nerve roots. Its main treatment is urgent surgical decompression. The high model score is most likely driven by network proximity to bladder and bowel dysfunction, which are downstream consequences of the condition. Antimuscarinic drugs can reduce detrusor overactivity, so a symptom-level link is conceivable. However, they do not address the underlying nerve compression.

There are further limits to this rationale. Cyclopentolate is a topical ophthalmic product with limited systemic exposure, so a meaningful effect on the bladder has not been established. Systemic anticholinergic exposure also carries risks such as confusion, tachycardia and urinary retention. The prediction should be regarded as a hypothesis only.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 203351 | Cyclogyl | Cyclopentolate hydrochloride | Eye drops 1% | Yes |
| 2603160 | Minims Cyclopentolate | Cyclopentolate hydrochloride | Eye drops 1%, single dose | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on the model score alone (Evidence Level L5). No trials or publications address cauda equina syndrome. The drug is available only as an ophthalmic solution, and the main treatment for the condition is surgical decompression.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe
- Mechanism of action data
- Preclinical or clinical evidence that cyclopentolate affects the relevant bladder or bowel outcomes at achievable exposure
- Evaluation of a suitable systemic formulation and route, with a systemic anticholinergic safety assessment

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-22 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Cyclogyl (cyclopentolate hydrochloride) prescribing information, Alcon Laboratories, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1d008c76-7210-4ace-90fa-7cd22762e12e) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

