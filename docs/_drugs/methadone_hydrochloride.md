---
layout: default
title: Methadone Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 334
evidence_level: L5
indication_count: 7
drugbank_id: DB00333
monitor_inn: "Methadone"
predicted_indications: ["Tourette syndrome", "nephrogenic syndrome of inappropriate antidiuresis", "trichotillomania", "headache disorder", "manic bipolar affective disorder", "trigeminal autonomic cephalalgia", "common cold"]
last_modified_at: 2026-12-22
description: "Methadone Hydrochloride: predicted new indication Tourette syndrome (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Methadone Hydrochloride
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **7** 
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

## Methadone Hydrochloride: Tourette syndrome
{: .text-alpha }

Note: The page language is English, so the main prediction is written once without a parenthetical local name: Tourette syndrome.

Correction to the title above, following the English-page rule:

## Methadone Hydrochloride: Mu-opioid receptor agonist → Tourette syndrome
{: .text-alpha }

## One-Sentence Summary

Methadone hydrochloride is a mu-opioid receptor agonist that is marketed in New Zealand in injection, oral liquid and tablet forms.
The TxGNN model predicts it may be useful for **Tourette syndrome**, but the support is thin: **no registered clinical trials** and only **one 1992 clinical report** that directly addresses the condition.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Tourette syndrome |
| TxGNN Prediction Score | 0.9976 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Number of Authorizations | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for methadone hydrochloride: "Methadone hydrochloride is a mu-agonist; a synthetic opioid with multiple actions qualitatively similar to those of morphine, the most prominent of which involves the central nervous system and organs composed of smooth muscle. The methadone withdrawal syndrome, although qualitatively similar to that of morphine, differs in that the onset is slower, the course is more prolonged, and the symptoms are less severe." ([DailyMed: Methadose Dispersible (methadone hydrochloride) prescribing information, SpecGx LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=544483e6-6f9d-4371-9e93-313e54e0ea05), label version 2026-08-04; accessed 2026-12-21.) Based on general pharmacology, methadone acts as a mu-opioid receptor agonist and an NMDA receptor antagonist. Opioid signalling can modulate dopamine pathways and cortico-striatal circuits, which are thought to be involved in tic generation, so a tic-suppressing effect is biologically plausible.

Two published items point in this direction. A 1992 clinical report (PMID 1728167) described methadone treatment of Tourette's disorder. A 2007 experimental paper (PMID 17102981) discusses opiate drugs in treatment-refractory OCD and Tourette syndrome, and links 5-HT2A-related behaviour to tics and compulsions. Both are old or preclinical, and no modern controlled data exist.

Because the one report that studies Tourette syndrome directly is a small case-level report, the evidence level is set at L5 (model prediction with essentially no controlled clinical support), rather than higher.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [1728167](https://pubmed.ncbi.nlm.nih.gov/1728167/) | 1992 | Case series / clinical report | The American Journal of Psychiatry | Report of methadone treatment in Tourette's disorder (no abstract available) |
| [17102981](https://pubmed.ncbi.nlm.nih.gov/17102981/) | 2007 | Preclinical / experimental | Psychopharmacology | Atypical opiates and 5-HT2A/C-mediated behaviour relevant to OCD; notes opiates are effective in treatment-refractory OCD and Tourette syndrome |
| [15247538](https://pubmed.ncbi.nlm.nih.gov/15247538/) | 2004 | Review | Current Opinion in Neurology | Review of non-genetic causes of chorea; only indirectly related |
| [39086469](https://pubmed.ncbi.nlm.nih.gov/39086469/) | 2024 | Review | Palliative Care and Social Practice | Review of novel analgesics for neuropathic pain in advanced cancer; not specific to Tourette syndrome |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2265710 | AFT | Methadone hydrochloride | Inj 10 mg per ml, 1 ml | Yes |
| 412325 | Biodone Extra Forte | Methadone hydrochloride | Oral liq 10 mg per ml | Yes |
| 361372 | Biodone | Methadone hydrochloride | Oral liq 2 mg per ml | Yes |
| 412341 | Biodone Forte | Methadone hydrochloride | Oral liq 5 mg per ml | Yes |
| 2639823 | Methadone BNM | Methadone hydrochloride | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

Other points drawn from the retrieved literature on methadone in other settings include dependence risk and QT prolongation, which would need careful assessment in any new use.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The TxGNN score is high, but there are no registered trials and the only direct clinical source is a single 1992 report. An opioid agonist with dependence and cardiac risks is hard to justify for a tic disorder without controlled evidence.

**To proceed, the following is needed:**
- Mechanism of action data and a clearer mechanistic link to tic suppression
- Package insert warnings and contraindications from Medsafe
- A systematic search for controlled or observational studies of opioids in Tourette syndrome
- A safety and dependence risk assessment against existing Tourette therapies

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Methadose Dispersible (methadone hydrochloride) prescribing information, SpecGx LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=544483e6-6f9d-4371-9e93-313e54e0ea05) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

