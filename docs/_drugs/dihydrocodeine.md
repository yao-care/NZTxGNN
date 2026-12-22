---
layout: default
title: Dihydrocodeine
parent: Model Prediction Only (L5)
nav_order: 151
drugbank_id: DB01551
evidence_level: L5
indication_count: 8
monitor_inn: "Dihydrocodeine"
predicted_indications: ["nasal cavity disease", "allergic urticaria", "papillary conjunctivitis", "faucial diphtheria", "cervical disc degenerative disorder", "headache disorder", "cold urticaria", "trigeminal autonomic cephalalgia"]
last_modified_at: 2026-11-24
description: "Dihydrocodeine: predicted new indication Nasal cavity disease (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Dihydrocodeine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **8** 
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

## Dihydrocodeine: opioid analgesic and antitussive → nasal cavity disease
{: .text-alpha }

## One-Sentence Summary

Dihydrocodeine is an opioid with antitussive and analgesic effects.
The TxGNN model predicts it may be relevant to **nasal cavity disease**, but **no clinical trials and no publications** directly support this prediction.
The evidence is model-based only and the recommendation is to hold.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Nasal cavity disease |
| TxGNN Prediction Score | 0.9999 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of dihydrocodeine as: Mu opioid receptor agonist ([ChEMBL CHEMBL2062266 (dihydrocodeine bitartrate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL2062266), CC BY-SA 3.0; accessed 2026-12-01.) Dihydrocodeine is an opioid with antitussive and analgesic effects, so it offers symptomatic relief rather than disease modification.

The prediction score is very high (0.9999), but nothing in the data compiled for this report directly tests the drug in nasal cavity disease. The score most likely reflects the overlap between nasal cavity conditions and upper airway conditions such as rhinitis, nasopharyngitis and the common cold, which are associated with the drug in the model's network. Any benefit would probably be limited to relief of symptoms such as cough, and not treatment of the underlying nasal disease.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 772887 | DHC Continus | Dihydrocodeine tartrate | Tab long-acting 60 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Current availability should be confirmed directly with Medsafe before any planning.

<!-- review:begin nz-lic-20261106-dihydrocodeine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The local data list one licence (a single-ingredient product), and its status is recorded as cancelled. The licence-level records and the market-level summary compiled for this report are not fully consistent, so current availability should be confirmed directly with Medsafe before any planning." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-dihydrocodeine-1 -->

## Safety Considerations

- **Drug Interactions**: The interaction screen returned 100 recorded interactions. Examples rated **Major** include alvimopan and bupropion. Examples rated **Moderate** include anticholinergics (atropine, hyoscyamine, glycopyrronium, dicyclomine), loperamide, eluxadoline, cimetidine, dexamethasone, aprepitant and 5-HT3 antagonists (granisetron, dolasetron).

Please refer to the package insert for warnings and contraindications, which were not available in the data compiled for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The TxGNN score is very high, but there are no clinical trials or publications on nasal cavity disease, so the evidence level is L5. Dihydrocodeine could at most give symptomatic relief, and it carries opioid dependence and misuse risks.

**To proceed, the following is needed:**
- Mechanism of action data and a defined, plausible mechanistic link to nasal cavity disease
- Package insert warnings and contraindications from Medsafe
- Confirmation of the current licence status in New Zealand
- Any clinical or observational study that directly addresses nasal cavity disease
- A benefit–risk assessment that accounts for opioid dependence, respiratory depression and the interactions listed above

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "The local data list one licence (a single-ingredient product), and its status is recorded as cancelled. The licence-level records and the ma" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-01 | "Detailed mechanism of action data is not currently available for this drug" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL2062266 (dihydrocodeine bitartrate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL2062266) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

