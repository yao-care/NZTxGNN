---
layout: default
title: Codeine Phosphate
parent: Model Prediction Only (L5)
nav_order: 135
evidence_level: L5
indication_count: 3
drugbank_id: DB00318
monitor_inn: "Codeine"
predicted_indications: ["nasal cavity disease", "trigeminal autonomic cephalalgia", "allergic urticaria"]
last_modified_at: 2026-12-22
description: "Codeine Phosphate: predicted new indication Nasal cavity disease (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Codeine Phosphate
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

## Codeine Phosphate: Nasal cavity disease
{: .text-alpha }

## One-Sentence Summary

Codeine phosphate is an opioid medicine marketed in New Zealand as single-ingredient tablets and as a paracetamol combination tablet.
The TxGNN model predicts it may be relevant to **nasal cavity disease**, with a score of 0.9993.
**No clinical trials** and only **1 publication** (a case report describing codeine as a possible cause of a nasal problem, not a treatment) are available, so there is no real therapeutic support for this prediction.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Nasal cavity disease |
| TxGNN Prediction Score | 0.9993 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Number of Authorizations | 4 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for codeine phosphate: "Codeine sulfate is an opioid agonist relatively selective for the mu-opioid receptor, but with a much weaker affinity than morphine. The analgesic properties of codeine have been speculated to come from its conversion to morphine, although the exact mechanism of analgesic action remains unknown." ([DailyMed: codeine sulfate prescribing information, Lannett Company, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5819bdf7-300e-45b8-8f3a-447b53656293), label version 2026-01-16; accessed 2026-12-21.) Codeine is generally known as a mu-opioid receptor agonist, partly converted to morphine in the body, and it is used for pain and cough relief. This general pharmacology does not offer a recognised route by which it would treat a disease of the nasal cavity.

The only study found is a 2007 case report of a rhinolith (a stone in the nose) that formed around a foreign body made of hardened codeine and opium material. In that report, codeine was part of the cause of the nasal problem, not a treatment for it. The very high TxGNN score is a computational output and should not be read as evidence of benefit. No mechanism-based rationale can be confirmed with the available data.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [17315836](https://pubmed.ncbi.nlm.nih.gov/17315836/) | 2007 | Case report | Ear, Nose, & Throat Journal | A 21-year-old man had a unilateral rhinolith formed around an impacted foreign body, a hardened mixture of codeine and opium ("opioma"); removed under local anaesthesia. Describes a cause of nasal disease, not a therapeutic effect. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2643200 | Noumed | Codeine phosphate | Tab 15 mg | Yes |
| 2643219 | Noumed | Codeine phosphate | Tab 30 mg | Yes |
| 2643227 | Noumed | Codeine phosphate | Tab 60 mg | Yes |
| 2461234 | Paracetamol + Codeine (Relieve) | Paracetamol with codeine | Tab paracetamol 500 mg with codeine phosphate 8 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The only evidence is a case report in which codeine-containing material contributed to a nasal problem. There are no trials and no plausible therapeutic mechanism, so the high model score is not supported by clinical data.

**To proceed, the following is needed:**
- Mechanism of action data and a mechanism-based rationale linking codeine to nasal cavity disease
- Package insert warnings and contraindications from Medsafe
- Any prospective or controlled studies directly examining codeine in nasal cavity disease (none identified so far)

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: codeine sulfate prescribing information, Lannett Company, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5819bdf7-300e-45b8-8f3a-447b53656293) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

