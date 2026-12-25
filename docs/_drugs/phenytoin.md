---
layout: default
title: Phenytoin
parent: Model Prediction Only (L5)
nav_order: 364
drugbank_id: DB00252
evidence_level: L5
indication_count: 3
last_modified_at: 2026-11-24
monitor_inn: "Phenytoin"
predicted_indications: ["trigeminal nerve neoplasm", "trigeminal neuralgia", "beta-ketothiolase deficiency"]
description: "Phenytoin: predicted new indication Trigeminal nerve neoplasm (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Phenytoin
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

## Phenytoin: Trigeminal nerve neoplasm
{: .text-alpha }

## One-Sentence Summary

Phenytoin is a long-established antiseizure medicine, originally used to treat epilepsy, including generalized tonic-clonic seizures, partial seizures and status epilepticus.
The TxGNN model predicts it may be effective for **trigeminal nerve neoplasm**, but there are **no clinical trials** and only **2 publications** retrieved, and these concern trigeminal neuralgia and Sturge-Weber syndrome rather than neoplasm. The prediction is therefore supported by model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Trigeminal nerve neoplasm |
| TxGNN Prediction Score | 0.9999 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for phenytoin: "The precise mechanism by which phenytoin exerts its therapeutic effect has not been established but is thought to involve the voltage-dependent blockade of membrane sodium channels resulting in a reduction in sustained high-frequency neuronal discharges." ([DailyMed: Extended Phenytoin Sodium (phenytoin sodium) prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=363cd347-d25e-42b9-9ce7-30642f3cb353), label version 2026-06-25; accessed 2026-11-20.) Phenytoin is generally known as a voltage-gated sodium channel blocker. It limits repetitive neuronal firing, and the pharmacology data compiled here list the sodium channel Nav1.2 (SCN2A) as a target. That mechanism fits epilepsy well.

The link to a trigeminal nerve neoplasm is weak. The very high TxGNN score most likely reflects network proximity to trigeminal neuralgia and seizure-related nodes, not any antitumour activity. Phenytoin has no established antineoplastic mechanism in this setting. The retrieved literature covers trigeminal neuralgia treatment and Sturge-Weber syndrome, not tumours. This looks like a model artefact, not a real repurposing opportunity.

The related condition **trigeminal neuralgia** (rank 9, score 0.9997) is much better supported mechanistically and clinically. It is covered under Conclusion and Next Steps.

## Clinical Trial Evidence

Currently no related clinical trials registered.

<!-- review:begin nz-lic-20261106-phenytoin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Phenytoin is currently marketed in New Zealand, and all 5 of the 5 licences are valid." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-phenytoin-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [17997704](https://pubmed.ncbi.nlm.nih.gov/17997704/) | 2007 | Review | Expert Rev Neurother | Overview of medical and surgical treatments for trigeminal neuralgia. It concerns a pain syndrome, not neoplasm. |
| [9157801](https://pubmed.ncbi.nlm.nih.gov/9157801/) | 1997 | Case series | An Esp Pediatr | Experience with 14 cases of Sturge-Weber syndrome (clinical features, course, treatment response). Not about neoplasm. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2619431 | Dilantin | Phenytoin sodium | Cap 100 mg | Yes |
| 2619458 | Dilantin | Phenytoin sodium | Cap 30 mg | Yes |
| 391646 | Hospira | Phenytoin sodium | Inj 50 mg per ml, 5 ml ampoule | Yes |
| 2619466 | Dilantin Paediatric | Phenytoin sodium | Oral liq 30 mg per 5 ml | Yes |
| 2619474 | Dilantin Infatab | Phenytoin sodium | Tab 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-phenytoin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for phenytoin. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "For phenytoin chewable tablets, peak levels occur 1½ to 3 hours after administration. Steady-state therapeutic levels are achieved at least 7 to 10 days (5 to 7 half-lives) after initiation of therapy with recommended doses of 300 mg/day." |
| Distribution | "Phenytoin is extensively bound to serum plasma proteins." |
| Elimination | "Clinical studies using phenytoin chewable tablets have shown an average plasma half-life of 14 hours with a range of 7 to 29 hours." |
| Metabolism | "Phenytoin is primarily metabolized by the hepatic cytochrome P450 enzyme CYP2C9 and to a lesser extent by CYP2C19. Because phenytoin is hydroxylated in the liver by an enzyme system which is saturable at high serum levels, small incremental doses may increase the half-life and produce very substantial increases in serum levels, when these are in the upper range." |
| Excretion | "Most of the drug is excreted in the bile as inactive metabolites which are then reabsorbed from the intestinal tract and excreted in the urine. Urinary excretion of phenytoin and its metabolites occurs partly with glomerular filtration but, more importantly, by tubular secretion." |

Source: [DailyMed: phenytoin prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=31e8a777-75b1-4f48-9682-0bcc3189ad26), label version 2026-05-19; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-phenytoin-1 -->

<!-- review:begin nz-lsmpc-20261225-phenytoin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Dilantin, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Dilantin is indicated for the control of generalised tonic-clonic (grand mal) and psychomotor seizures.
> Dilantin will prevent or effectively decrease the incidence and severity of convulsive seizures in a high percentage of cases, with patients exhibiting little tendency to become resistant to its action.

Source: [Dilantin — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/Dilantincapsusptab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2619431; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-phenytoin-1 -->

## Safety Considerations

The knowledge graph flags the following conditions as contraindication-related for phenytoin (this comes from graph data, not from package insert text):

- **Cardiac:** long QT syndrome (including familial), torsades de pointes, hypotensive disorder
- **Liver:** liver failure, liver disease, hepatic coma, hepatic encephalopathy, gallbladder disease
- **Kidney:** kidney disease, pyoureter
- **Blood:** thrombocytopenia, neutropenia, agranulocytosis
- **Metabolic:** hyperglycemia, diabetes mellitus, diabetic ketoacidosis, inherited porphyria / porphyria
- **Autoimmune:** systemic lupus erythematosus (including paediatric)
- **Respiratory and sleep:** obstructive sleep apnea, sleep apnea syndrome, congenital central hypoventilation syndrome, Haddad syndrome
- **Psychiatric:** anxiety disorder, neurotic disorder, dysthymic disorder, substance abuse/dependence

Published case reports in the retrieved literature also describe phenytoin-associated thrombocytopenia, hyperglycemia and diabetic ketoacidosis, and erythema multiforme in patients receiving cranial radiotherapy (EMPACT syndrome). The EMPACT reports matter in oncology settings involving the brain.

For drug interactions, the only entry is pharmacological (target: Nav1.2 / SCN2A) and is not a drug-drug interaction. Please refer to the package insert for formal warnings, contraindications and interactions.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction for trigeminal nerve neoplasm rests on model score alone (L5). There are no trials, the literature does not address tumours, and no antineoplastic mechanism is known.

<!-- review:begin nz-lic-20261106-phenytoin-2 -->

> **Review correction (2026-11-06)**: Originally stated: "There are no trials, the literature does not address tumours, and no antineoplastic mechanism is known. The product is also no longer licensed in New Zealand." Removed: it conflicted with the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-phenytoin-2 -->

**Other predicted indications in the data (all Hold unless noted):**
- **Trigeminal neuralgia (L3, "Research Question"):** The most plausible repurposing direction. Phenytoin shares the sodium channel mechanism of carbamazepine, the first-line therapy. Retrospective data support IV phenytoin for acute exacerbations (a 144-case cohort and another retrospective cohort), but guidelines treat it as non-first-line, and evidence for it is weak with no RCTs.
- **Reflex and stimulus-induced seizures** (micturition-induced, thinking, audiogenic, eating, orgasm-induced, startle, reading): These are subtypes within the existing epilepsy indication, so they are not true repurposing. Support is mostly preclinical or case-report level.
- **Beta-ketothiolase deficiency (L5):** No mechanistic link; the score of 0.9995 comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

**To proceed, the following is needed:**
- A package insert for phenytoin (Medsafe warnings and contraindications are missing, which blocks safety screening)
- Mechanism of action data from DrugBank
- For trigeminal neuralgia: a focused evidence review or a trial comparing phenytoin (especially IV for acute crises) with standard therapy, plus a decision on whether a licensed product could be re-supplied in New Zealand
- For trigeminal nerve neoplasm: preclinical or clinical evidence of antitumour activity, otherwise this indication should be deprioritised

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Phenytoin is currently marketed in New Zealand, and all 5 of the 5 licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "The product is also no longer licensed in New Zealand" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism of action data is not currently available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Extended Phenytoin Sodium (phenytoin sodium) prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=363cd347-d25e-42b9-9ce7-30642f3cb353) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: phenytoin prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=31e8a777-75b1-4f48-9682-0bcc3189ad26) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Dilantin added as a quotation | Added a sourced section | [Dilantin — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/Dilantincapsusptab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

