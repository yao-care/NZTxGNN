---
layout: default
title: Codeine
parent: Model Prediction Only (L5)
nav_order: 116
drugbank_id: DB00318
evidence_level: L5
indication_count: 3
monitor_inn: "Codeine"
predicted_indications: ["nasal cavity disease", "trigeminal autonomic cephalalgia", "allergic urticaria"]
last_modified_at: 2026-11-19
description: "Codeine: predicted new indication nasal cavity disease (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Codeine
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

## Codeine: opioid μ-receptor agonist → nasal cavity disease
{: .text-alpha }

## One-Sentence Summary

Codeine is an opioid analgesic that acts on the μ-opioid receptor and is used for pain, cough and diarrhoea.
The TxGNN model predicts it may be relevant to **nasal cavity disease**, but the data compiled for this report contain **no clinical trials** and only **1 publication**, a case report that describes an adverse-event association rather than a benefit.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | nasal cavity disease |
| TxGNN Prediction Score | 0.9993 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for codeine: "Codeine sulfate is an opioid agonist relatively selective for the mu-opioid receptor, but with a much weaker affinity than morphine. The analgesic properties of codeine have been speculated to come from its conversion to morphine, although the exact mechanism of analgesic action remains unknown." ([DailyMed: codeine sulfate prescribing information, Lannett Company, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5819bdf7-300e-45b8-8f3a-447b53656293), label version 2026-01-16; accessed 2026-11-19.) Codeine is known as an opioid agonist at the μ-opioid receptor (OPRM1), with pain-relieving, cough-suppressing and mild secretion-drying effects.

The high TxGNN score (0.9993) most likely reflects closeness in the network to upper-airway conditions such as rhinitis and the common cold, not a distinct mechanism for nasal cavity disease. Codeine's pharmacology offers only a weak rationale for structural or inflammatory disease inside the nose.

The one retrieved publication reports a rhinolith (a nasal stone) that formed around a hardened codeine–opium mixture lodged in the nose. This is a possible adverse-event or misuse association, not evidence of therapeutic benefit. The prediction should therefore be treated as a model signal only.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [17315836](https://pubmed.ncbi.nlm.nih.gov/17315836/) | 2007 | Case report | Ear, Nose & Throat Journal | A 21-year-old man with nasal obstruction and foul-smelling discharge had a rhinolith formed around a foreign body made of hardened codeine and opium ("opioma"); removed under local anaesthesia. No therapeutic effect described. |

---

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

---

<!-- review:begin nz-pk-20261224-codeine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for codeine (listed in the United States as codeine sulfate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Metabolism | "About 70% to 80% of the administered dose of codeine is metabolized by conjugation with glucuronic acid to codeine-6-glucuronide (C6G) and via O -demethylation to morphine (about 5% to 10%) and N -demethylation to norcodeine (about 10%) respectively. UDP-glucuronosyltransferase (UGT) 2B7 and 2B4 are the major enzymes mediating glucuronidation of codeine to C6G." |
| Excretion | "Approximately 90% of the total dose of codeine is excreted through the kidneys, of which approximately 10% is unchanged codeine. Plasma half-lives of codeine and its metabolites have been reported to be approximately 3 hours." |

Source: [DailyMed: codeine sulfate prescribing information, Lannett Company, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5819bdf7-300e-45b8-8f3a-447b53656293), label version 2026-01-16; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-codeine-1 -->

## Safety Considerations

Please refer to the package insert for safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
No clinical trial or study directly tests codeine as a treatment for nasal cavity disease. The only publication is a case report of an adverse-event association. The high model score is therefore not supported by any direct evidence.

**To proceed, the following is needed:**
- Mechanism-of-action data and a clear biological rationale for nasal cavity disease
- Package insert warnings and contraindications from the regulator
- Controlled clinical evidence showing therapeutic benefit, not only case reports
- A review of the opioid dependence and misuse risks if any use were considered

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism-of-action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: codeine sulfate prescribing information, Lannett Company, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5819bdf7-300e-45b8-8f3a-447b53656293) |
| 2026-12-24 | Pharmacokinetics section added (Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: codeine sulfate prescribing information, Lannett Company, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5819bdf7-300e-45b8-8f3a-447b53656293) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

