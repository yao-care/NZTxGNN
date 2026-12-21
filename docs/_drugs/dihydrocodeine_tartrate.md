---
layout: default
title: Dihydrocodeine Tartrate
parent: Model Prediction Only (L5)
nav_order: 171
evidence_level: L5
indication_count: 8
drugbank_id: DB01551
monitor_inn: "Dihydrocodeine"
predicted_indications: ["nasal cavity disease", "allergic urticaria", "papillary conjunctivitis", "faucial diphtheria", "cervical disc degenerative disorder", "headache disorder", "cold urticaria", "trigeminal autonomic cephalalgia"]
last_modified_at: 2026-12-22
description: "Dihydrocodeine Tartrate: predicted new indication Nasal cavity disease (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Dihydrocodeine Tartrate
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

## Dihydrocodeine Tartrate: Nasal cavity disease
{: .text-alpha }

## One-Sentence Summary

Dihydrocodeine Tartrate is an opioid-class analgesic and antitussive agent whose regulatory and pharmacological data could not be fully retrieved in this analysis cycle.
Without predicted indications, clinical trial linkage, or confirmed mechanism-of-action data, this candidate cannot proceed past the intake stage.

---

## Quick Overview

| Item | Content |
|------|---------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Nasal cavity disease |
| TxGNN Prediction Score | 0.9999 |
| Evidence Level | L5 (model prediction only — and none present) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Number of Authorizations | 1 |
| Recommended Decision | **Hold** |

---

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of dihydrocodeine tartrate as: Mu opioid receptor agonist ([ChEMBL CHEMBL2062266 (dihydrocodeine bitartrate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL2062266), CC BY-SA 3.0; accessed 2026-12-21.)
Based on general pharmacological knowledge, Dihydrocodeine Tartrate is a semi-synthetic opioid derived from codeine. It binds to µ-opioid receptors in the central nervous system to produce analgesic and antitussive effects, and is typically indicated for moderate-to-severe pain and non-productive cough.

However, because `original_moa` is flagged as a data gap (DG002) and `original_indications` was not populated in this submission, this evaluation cannot formally verify the mechanistic basis for any proposed repurposing direction.

This is a critical issue requiring upstream investigation before proceeding.

---

## Clinical Trial Evidence

Currently no related clinical trials registered under this Evidence Pack's predicted indications (no indications returned by TxGNN).

---

## Literature Evidence

Currently no related literature available within this Evidence Pack (no indications returned by TxGNN to anchor a literature search).

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 772887 | DHC Continus | Dihydrocodeine tartrate | Tab long-acting 60 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

This drug is **not marketed in New Zealand**.

---

## Safety Considerations

Please refer to the package insert for safety information.

> **Note:** Both `key_warnings` and `contraindications` were returned as data gaps (DG001). The DDI query returned no interactions. As Dihydrocodeine Tartrate is an opioid, standard opioid-class warnings (respiratory depression, dependence liability, CNS depression interactions) should be assumed until formal package insert data is retrieved.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
There is no evidence base on which to conduct a repurposing evaluation at this time.

**To proceed, the following is needed:**

- **DG001 (Blocking):** Retrieve TFDA package insert PDF and extract warnings and contraindications — this is a prerequisite for safety screening
- **DG002 (High):** Query DrugBank API to confirm mechanism of action and pharmacological class
- **Regulatory baseline:** Confirm whether any international regulatory bodies (EMA, FDA, PMDA) hold approvals that can serve as a proxy indication profile
- **DrugBank ID resolution:** The `drugbank_id` field is null — this must be resolved to enable DDI lookups and pharmacological class assignment

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Currently, detailed mechanism of action data is not available for this Evidence Pack" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL2062266 (dihydrocodeine bitartrate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL2062266) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

