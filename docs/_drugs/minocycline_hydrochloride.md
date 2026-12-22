---
layout: default
title: Minocycline Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 356
evidence_level: L5
indication_count: 2
drugbank_id: DB01017
monitor_inn: "Minocycline"
predicted_indications: ["punctate epithelial keratoconjunctivitis", "exposure keratitis"]
last_modified_at: 2026-12-23
description: "Minocycline Hydrochloride: predicted new indication Punctate epithelial keratoconjunctivitis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Minocycline Hydrochloride
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **2** 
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

## Minocycline Hydrochloride: Punctate epithelial keratoconjunctivitis
{: .text-alpha }

## One-Sentence Summary

Minocycline is a tetracycline antibiotic, and the TxGNN model predicts it may be effective for **punctate epithelial keratoconjunctivitis**, a form of damage to the surface of the eye.
The data compiled for this report contain **no clinical trials** and **no publications** supporting this direction, so it rests on the model prediction alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Punctate epithelial keratoconjunctivitis |
| TxGNN Prediction Score | 0.9963 |
| Evidence Level | L5 (model prediction only) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of Authorizations | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of minocycline hydrochloride as: Bacterial 70S ribosome inhibitor ([ChEMBL CHEMBL1200881 (minocycline hydrochloride): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1200881), CC BY-SA 3.0; accessed 2026-12-22.) The points below come from general pharmacology knowledge and remain a hypothesis.

Minocycline is a tetracycline with anti-inflammatory activity as well as antibacterial activity. It can inhibit matrix metalloproteinases such as MMP-9, and it may alter bacterial lipase activity at the eyelid margin. This could matter when damage to the eye surface is driven by meibomian gland dysfunction (blocked or faulty oil glands in the eyelids), blepharitis (eyelid inflammation) or ocular rosacea.

The link is indirect. Punctate epithelial changes have many causes, including viral infection, dry eye, toxicity and contact lens wear. The rationale therefore does not extend to the condition as a whole.

**Second prediction: exposure keratitis (score 0.9920).** The rationale here is weak. This condition mainly results from incomplete eyelid closure or inadequate coverage of the cornea, which minocycline would not correct. MMP inhibition might in theory limit further tissue breakdown or support healing, but only as an add-on. This prediction is also at evidence level L5.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 690805 | Minomycin | Minocycline hydrochloride | Cap 100 mg | No |
| 472212 | Mino-tabs | Minocycline hydrochloride | Tab 50 mg | No |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Minocycline is marketed in New Zealand.

- **Minomycin**: 100 mg capsule
- **Mino-tabs**: 50 mg tablet

Both are solid dose forms taken by mouth. No eye preparation is listed, so use for either predicted condition would involve systemic exposure.

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high, but no clinical trials or publications were identified to support it. The mechanistic link is plausible only for some causes of the condition, and safety information has not yet been reviewed.

**To proceed, the following is needed:**
- Download and review the Medsafe package insert for warnings and contraindications. This is required before any safety screening.
- Obtain detailed mechanism of action data, for example from DrugBank.
- Run a targeted literature and trial search on minocycline and related tetracyclines in ocular surface disease, including meibomian gland dysfunction, blepharitis and ocular rosacea. Findings in these related conditions would be indirect evidence only.
- Define which patient subgroup, if any, has an underlying cause that minocycline could plausibly treat.
- Assess whether the benefit of an oral antibiotic would justify its systemic risks and the risk of antimicrobial resistance.

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-22 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL1200881 (minocycline hydrochloride): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1200881) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

