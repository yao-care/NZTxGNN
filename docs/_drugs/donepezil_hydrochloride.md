---
layout: default
title: Donepezil Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 185
evidence_level: L5
indication_count: 8
drugbank_id: DB00843
monitor_inn: "Donepezil"
predicted_indications: ["psychogenic movement disorders", "chronic tic disorder", "primary orthostatic tremor", "extrapyramidal and movement disease", "benign shuddering attacks", "tremor-nystagmus-duodenal ulcer syndrome", "benign paroxysmal tonic upgaze of childhood with ataxia", "lingual-facial-buccal dyskinesia"]
last_modified_at: 2026-12-22
description: "Donepezil Hydrochloride: predicted new indication Psychogenic movement disorders (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Donepezil Hydrochloride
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

## Donepezil Hydrochloride: Psychogenic movement disorders
{: .text-alpha }

## One-Sentence Summary

Donepezil hydrochloride is an acetylcholinesterase inhibitor that is marketed in New Zealand.
The TxGNN model predicts it may be relevant to **psychogenic movement disorders**, but the data compiled for this report contain **no clinical trials** and only **2 publications**, both case reports in which donepezil appeared to cause movement abnormalities rather than treat them.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Psychogenic movement disorders |
| TxGNN Prediction Score | 0.9923 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of Authorizations | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for donepezil hydrochloride: "Current theories on the pathogenesis of the cognitive signs and symptoms of Alzheimer's disease attribute some of them to a deficiency of cholinergic neurotransmission. Donepezil hydrochloride is postulated to exert its therapeutic effect by enhancing cholinergic function." ([DailyMed: donepezil hydrochloride prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=41c095b6-acd9-4627-a813-bbca7ecafee5), label version 2026-11-19; accessed 2026-12-21.) Donepezil is known as a cholinesterase inhibitor, which raises acetylcholine levels in the brain.

The two retrieved publications point in the opposite direction from a treatment benefit. One reports Pisa syndrome (a sustained sideways bending of the trunk) in a patient taking donepezil, possibly made worse by interactions with other medicines. The other reports cervical dystonia (abnormal neck posture) in a patient with dementia with Lewy bodies after starting donepezil, which resolved after the drug was stopped. In both cases donepezil seems to have caused the movement problem through excess cholinergic activity.

Neither paper studies psychogenic movement disorders themselves. The high model score is most likely a network-proximity artefact and conflicts with these clinical reports, so no therapeutic rationale is supported at present.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [28104598](https://pubmed.ncbi.nlm.nih.gov/28104598/) | 2017 | Case report | Age and Ageing | Pisa syndrome caused by donepezil, possibly precipitated by pharmacokinetic interactions; it was not recognised at first, increasing disability and carer stress |
| [20235482](https://pubmed.ncbi.nlm.nih.gov/20235482/) | 2010 | Case report | Rinsho Shinkeigaku | Cervical dystonia in a patient with dementia with Lewy bodies; it resolved after stopping donepezil and recurred on re-challenge |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2666898 | Ipca-Donepezil | Donepezil hydrochloride | Tab 10 mg | Yes |
| 2666871 | Ipca-Donepezil | Donepezil hydrochloride | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

- **Movement disorders as adverse effects:** The retrieved case reports describe Pisa syndrome and cervical dystonia associated with donepezil, which reversed on stopping the drug. This is a safety signal that argues against use in movement disorders.

For other safety information, please refer to the package insert.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
There are no clinical trials, and the only two publications are case reports of donepezil causing movement abnormalities. No study addresses psychogenic movement disorders directly, so the evidence level is L5 and the high TxGNN score is not supported by clinical data.

**To proceed, the following is needed:**
- Mechanism of action data to assess whether any rationale exists for this condition
- Package insert warnings and contraindications from Medsafe
- Any controlled studies directly examining donepezil in psychogenic movement disorders, together with a review of the movement-disorder adverse effect signal

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: donepezil hydrochloride prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=41c095b6-acd9-4627-a813-bbca7ecafee5) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

