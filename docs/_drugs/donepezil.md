---
layout: default
title: Donepezil
parent: Model Prediction Only (L5)
nav_order: 164
drugbank_id: DB00843
evidence_level: L5
indication_count: 8
last_modified_at: 2026-11-24
monitor_inn: "Donepezil"
predicted_indications: ["psychogenic movement disorders", "chronic tic disorder", "primary orthostatic tremor", "extrapyramidal and movement disease", "benign shuddering attacks", "tremor-nystagmus-duodenal ulcer syndrome", "benign paroxysmal tonic upgaze of childhood with ataxia", "lingual-facial-buccal dyskinesia"]
description: "Donepezil: predicted new indication Top-ranked prediction: psychogenic movement disorders. Best-supported candidate: chronic tic disorder (psychogenic move… (evidence level L5). Approved use: Not rec…"
---

# Donepezil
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

## Donepezil: Top-ranked prediction: psychogenic movement disorders. Best-supported candidate: chronic tic disorder (psychogenic movement disorders)
{: .text-alpha }

## One-Sentence Summary

Donepezil is an acetylcholinesterase inhibitor originally used to treat Alzheimer disease.
The TxGNN model predicts it may be effective for **chronic tic disorder** (the top-ranked prediction, psychogenic movement disorders, has no supporting evidence, so this report focuses on the best-supported candidate),
with **0 registered clinical trials** and **5 publications** currently supporting this direction, mostly small, uncontrolled or preclinical studies.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Top-ranked prediction: psychogenic movement disorders. Best-supported candidate: chronic tic disorder (psychogenic movement disorders) |
| TxGNN Prediction Score | 0.9923 |
| Evidence Level | L5 for the top-ranked prediction; L3 for chronic tic disorder |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold (top-ranked prediction); Proceed with Guardrails as a research question for chronic tic disorder |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for donepezil: "Current theories on the pathogenesis of the cognitive signs and symptoms of Alzheimer’s disease attribute some of them to a deficiency of cholinergic neurotransmission. Donepezil hydrochloride is postulated to exert its therapeutic effect by enhancing cholinergic function." ([DailyMed: Aricept (donepezil hydrochloride) prescribing information, Eisai Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=98e451e1-e4d7-4439-a675-c5457ba20975), label version 2021-12-30; accessed 2026-11-19.) Based on known information, donepezil is a selective acetylcholinesterase inhibitor (the pharmacology data show it acts on the ACHE target and is about 188-fold more selective for acetylcholinesterase than butyrylcholinesterase). By blocking the breakdown of acetylcholine, it raises central cholinergic tone. Its efficacy in Alzheimer disease is established, and mechanistically it may be applicable to movement disorders.

**Top-ranked prediction (psychogenic movement disorders):** No trials or literature were found. A cholinergic link to functional movement disorders is speculative and not supported by the data, so this prediction rests on the model score alone.

**Chronic tic disorder (best-supported candidate):** Striatal cholinergic dysfunction has been proposed in tics and ADHD. Mouse studies (PMIDs 14643839, 16045972) suggest donepezil modulates serotonergic and cholinergic circuits in a head-twitch model used to mimic tics. Small clinical reports and an 18-week open-label study in children and adolescents with tics and ADHD point the same way. The evidence is limited and mostly uncontrolled.

**Other predictions in the list:**
- *Extrapyramidal and movement disease* (L3) and *lingual-facial-buccal dyskinesia* (L4): cholinergic augmentation may correct the striatal dopamine-acetylcholine imbalance, and one report describes benefit in tardive movement disorders. However, a 2025 systematic review and several case reports and pharmacovigilance studies describe donepezil-associated movement disorders (such as Pisa syndrome and jaw tremor), so the direction of effect is uncertain.
- *Primary orthostatic tremor*, *benign shuddering attacks*, *tremor-nystagmus-duodenal ulcer syndrome* and *benign paroxysmal tonic upgaze of childhood with ataxia*: prediction only, with no direct supporting evidence.

## Clinical Trial Evidence

Currently no related clinical trials registered for any of the predicted indications.

## Literature Evidence

**Chronic tic disorder**

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [18343255](https://pubmed.ncbi.nlm.nih.gov/18343255/) | 2008 | Clinical study (likely open-label, 18 weeks) | Clinical Therapeutics | Donepezil in children and adolescents with tics and ADHD; premise is striatal cholinergic dysfunction |
| [10440471](https://pubmed.ncbi.nlm.nih.gov/10440471/) | 1999 | Case report/series | Journal of Clinical Psychopharmacology | Donepezil for Tourette's disorder and ADHD |
| [16986157](https://pubmed.ncbi.nlm.nih.gov/16986157/) | 2006 | Commentary/case report | Movement Disorders | Asks whether donepezil is also effective in Tourette's syndrome |
| [16045972](https://pubmed.ncbi.nlm.nih.gov/16045972/) | 2005 | Preclinical (mouse) | Pharmacology, Biochemistry, and Behavior | Donepezil, nicotine and haloperidol effects on the central serotonergic system; implications for Tourette's |
| [14643839](https://pubmed.ncbi.nlm.nih.gov/14643839/) | 2003 | Preclinical (mouse) | Pharmacology, Biochemistry, and Behavior | Donepezil reduced DOI-induced head twitch response, a proposed tic model |

**Extrapyramidal and movement disease**

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [40224553](https://pubmed.ncbi.nlm.nih.gov/40224553/) | 2025 | Systematic review | Brain Circulation | Movement disorders associated with acetylcholinesterase inhibitors in Alzheimer's dementia (safety signal) |
| [15669896](https://pubmed.ncbi.nlm.nih.gov/15669896/) | 2005 | Clinical study | Journal of Clinical Psychiatry | Reported benefit of donepezil in elderly patients with tardive movement disorders |

**Lingual-facial-buccal dyskinesia**

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [29553158](https://pubmed.ncbi.nlm.nih.gov/29553158/) | 2018 | Systematic review (Cochrane) | Cochrane Database of Systematic Reviews | Cholinergic medication for antipsychotic-induced tardive dyskinesia; donepezil-specific effect not clear from the title |
| [15610922](https://pubmed.ncbi.nlm.nih.gov/15610922/) | 2004 | Meta-analysis of RCTs | Progress in Neuro-Psychopharmacology & Biological Psychiatry | Cholinergic drugs, including donepezil, for neuroleptic-induced tardive dyskinesia |
| [24127392](https://pubmed.ncbi.nlm.nih.gov/24127392/) | 2014 | Pharmacovigilance study | Pharmacotherapy | Cholinesterase inhibitors and Pisa syndrome (a safety signal) |

No literature was found for psychogenic movement disorders, primary orthostatic tremor, benign shuddering attacks, or benign paroxysmal tonic upgaze of childhood with ataxia. The only paper retrieved for tremor-nystagmus-duodenal ulcer syndrome concerns Behçet disease and is indirect.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2666898 | Ipca-Donepezil | Donepezil hydrochloride | Tab 10 mg | Yes |
| 2666871 | Ipca-Donepezil | Donepezil hydrochloride | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-donepezil-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for donepezil (listed in the United States as donepezil hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Pharmacokinetics of donepezil are linear over a dose range of 1-10 mg given once daily. The rate and extent of absorption of donepezil hydrochloride tablets are not influenced by food. Based on population pharmacokinetic analysis of plasma donepezil concentrations measured in patients with Alzheimer's disease, following oral dosing, peak plasma concentration is achieved for donepezil hydrochloride 23 mg tablets in approximately 8 hours, compared with 3 hours for donepezil hydrochloride 10 mg tablets. Peak plasma concentrations were about 2-fold higher for donepezil hydrochloride 23 mg tablets than donepezil hydrochloride 10 mg tablets." |

Source: [DailyMed: donepezil hydrochloride prescribing information, Unichem Pharmaceuticals (USA), Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1a8906ce-96dc-4bc8-81c1-5db67a187aac), label version 2025-12-19; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-donepezil-1 -->

## Safety Considerations

- **Contraindications and cautions flagged in the knowledge graph** (not taken from package insert text): epilepsy, asthma (including intrinsic and allergic asthma), bladder neck obstruction, active peptic ulcer disease, sick sinus syndrome (including the familial form), and atrioventricular block.
- **Pharmacological target:** donepezil acts on acetylcholinesterase (ACHE), and this is the only interaction entry recorded.
- **Predicted-indication concerns:** increased cholinergic activity may aggravate duodenal ulcer, and donepezil has been associated with drug-induced movement disorders (Pisa syndrome, jaw tremor). Paediatric safety would need evaluation for chronic tic disorder.

Please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold (top-ranked prediction, psychogenic movement disorders); Proceed with Guardrails as a research question for chronic tic disorder**

**Rationale:**
- The top-ranked prediction has a high model score but no trials or literature, so it cannot be advanced. Chronic tic disorder has the most consistent supporting signal (an open-label paediatric study, case reports, and mouse models), but it is small, uncontrolled and has no registered trials. Movement-disorder predictions also carry a conflicting safety signal.

<!-- review:begin nz-lic-20261106-donepezil-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Movement-disorder predictions also carry a conflicting safety signal. / Both New Zealand licences are cancelled, so there is currently no marketed product in the country." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-donepezil-1 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe (currently missing and blocking safety screening)
- Detailed mechanism of action data from DrugBank
- Confirmation of the design and outcomes of the tic and ADHD studies (PMIDs 18343255, 10440471, 16986157)
- A controlled trial design for chronic tic disorder, with a paediatric safety plan covering gastrointestinal, cardiac (bradycardia, conduction block) and extrapyramidal effects
- Clarification of the regulatory pathway

<!-- review:begin nz-lic-20261106-donepezil-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the regulatory pathway, since the existing licences are cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-donepezil-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both New Zealand licences are cancelled, so there is currently no marketed product in the country" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since the existing licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Aricept (donepezil hydrochloride) prescribing information, Eisai Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=98e451e1-e4d7-4439-a675-c5457ba20975) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: donepezil hydrochloride prescribing information, Unichem Pharmaceuticals (USA), Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1a8906ce-96dc-4bc8-81c1-5db67a187aac) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

