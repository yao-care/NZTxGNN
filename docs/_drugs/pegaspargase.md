---
layout: default
title: Pegaspargase
parent: Model Prediction Only (L5)
nav_order: 353
evidence_level: L5
indication_count: 7
last_modified_at: 2026-11-24
monitor_inn: "PEGASPARGASE"
predicted_indications: ["pregerminal center chronic lymphocytic leukemia/small lymphocytic lymphoma", "chronic lymphocytic leukemia/small lymphocytic lymphoma with immunoglobulin heavy chain variable-region gene somatic hypermutation", "follicular lymphoma", "methylcobalamin deficiency type cblE", "lymphoid neoplasm", "Hodgkins lymphoma", "blast phase chronic myelogenous leukemia, BCR-ABL1 positive"]
description: "Pegaspargase: predicted new indication Pregerminal center chronic lymphocytic leukemia/small lymphocytic lymphoma (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Pegaspargase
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

## Pegaspargase: Pregerminal center chronic lymphocytic leukemia/small lymphocytic lymphoma
{: .text-alpha }

## One-Sentence Summary

Pegaspargase is a PEGylated form of L-asparaginase, originally used to treat acute lymphoblastic leukaemia (ALL).
The TxGNN model predicts it may be effective for **precursor lymphoblastic lymphoma/leukaemia**, with **33 clinical trials** and **19 publications** currently linked to this prediction. However, this is essentially a confirmation of its existing indication rather than a true new use, because the predicted disease is closely related to the original one.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Pregerminal center chronic lymphocytic leukemia/small lymphocytic lymphoma |
| TxGNN Prediction Score | 0.9995 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Proceed with Guardrails |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for pegaspargase: "L-asparaginase is an enzyme that catalyzes the conversion of the amino acid L-asparagine into aspartic acid and ammonia. The pharmacological effect of ONCASPAR is thought to be based on the killing of leukemic cells due to depletion of plasma asparagine." ([DailyMed: Oncaspar (pegaspargase) prescribing information, Servier Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ac7b6a6f-6ddb-48c6-8088-d8a8e3fea6ce), label version 2024-10-07; accessed 2026-11-19.) Based on known information, pegaspargase is a PEGylated L-asparaginase that depletes circulating asparagine. Lymphoblasts have low asparagine synthetase expression and depend on asparagine from the blood, so depleting it causes selective leukaemic cell death.

The predicted indication is the same disease family as the original one (precursor lymphoblastic leukaemia and lymphoma are the same biological entity at different sites of presentation). The mechanism is therefore the same as in the established ALL use. This is not a true repurposing case; it supports the original indication. Pegaspargase is a standard part of multi-agent backbones in large Phase 3 trials, including COG AALL1231, AALL0434 and ALLR3.

Other predictions in the data are much weaker. Lymphoid neoplasm has indirect, mainly ALL-based support. Hodgkin lymphoma, blast-phase CML, CLL/SLL, follicular lymphoma and cblE deficiency have little or no supporting evidence (see the note at the end).

## Clinical Trial Evidence

The table lists the 10 most relevant trials (the data contain 33 in total). In almost all of them pegaspargase is one component of a combination regimen, so its individual effect cannot be isolated.

<!-- review:begin nz-lic-20261031-pegaspargase-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The only New Zealand licence has been cancelled, so product availability would need to be verified before any use." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-pegaspargase-1 -->

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00967057](https://clinicaltrials.gov/study/NCT00967057) | Phase 3 | Completed | 470 | International trial of combination chemotherapy in relapsed/refractory ALL |
| [NCT00103285](https://clinicaltrials.gov/study/NCT00103285) | Phase 3 | Completed | 5377 | Combination chemotherapy regimens in newly diagnosed standard-risk B-precursor ALL |
| [NCT00905034](https://clinicaltrials.gov/study/NCT00905034) | Phase 2 | Completed | 37 | MOAD regimen (methotrexate, vincristine, pegylated asparaginase, dexamethasone) in ALL salvage |
| [NCT00890656](https://clinicaltrials.gov/study/NCT00890656) | Phase 2 | Completed | 90 | Augmented hyper-CVAD salvage regimen in ALL |
| [NCT05602194](https://clinicaltrials.gov/study/NCT05602194) | Phase 3 | Active, not recruiting | 440 | Levocarnitine to prevent asparaginase-associated liver toxicity (safety, not efficacy) |
| [NCT02003222](https://clinicaltrials.gov/study/NCT02003222) | Phase 3 | Active, not recruiting | 488 | Blinatumomab added to chemotherapy in newly diagnosed B-ALL; pegaspargase is in the backbone |
| [NCT03643276](https://clinicaltrials.gov/study/NCT03643276) | Phase 3 | Recruiting | 5000 | AIEOP-BFM ALL 2017 protocol for children and adolescents |
| [NCT03914625](https://clinicaltrials.gov/study/NCT03914625) | Phase 3 | Active, not recruiting | 6720 | Blinatumomab with chemotherapy in standard-risk B-ALL and localized B-lymphoblastic lymphoma |
| [NCT01403415](https://clinicaltrials.gov/study/NCT01403415) | Phase 1 | Completed | 13 | Temsirolimus with re-induction chemotherapy including pegaspargase in relapsed paediatric ALL/NHL |
| [NCT02419469](https://clinicaltrials.gov/study/NCT02419469) | Phase 2 | Terminated | 1 | Augmented BFM plus ofatumumab; terminated with one patient, no usable data |

<!-- review:begin nz-ct-20261224-pegaspargase-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name pegaspargase and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| lymphoid neoplasm | [NCT03914625](https://clinicaltrials.gov/study/NCT03914625) | Phase 3 | Active Not Recruiting | 6720 | 2019-07-03 | 2027-09-30 |
| lymphoid neoplasm | [NCT06376721](https://clinicaltrials.gov/study/NCT06376721) | Phase 1/2 | Recruiting | 43 | 2024-04-14 | 2027-10-31 |
| lymphoid neoplasm | [NCT01005914](https://clinicaltrials.gov/study/NCT01005914) | Phase 2 | Terminated | 11 | 2009-06 | 2014-05 |
| lymphoid neoplasm | [NCT01403415](https://clinicaltrials.gov/study/NCT01403415) | Phase 1 | Completed | 13 | 2011-09 | – |

Source: trial registry records collected for this report (ClinicalTrials.gov); 4 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-pegaspargase-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [35271306](https://pubmed.ncbi.nlm.nih.gov/35271306/) | 2022 | RCT | J Clin Oncol | COG AALL1231: bortezomib in newly diagnosed T-ALL and T-lymphoblastic lymphoma |
| [32813610](https://pubmed.ncbi.nlm.nih.gov/32813610/) | 2020 | RCT | J Clin Oncol | COG AALL0434: nelarabine in newly diagnosed T-ALL |
| [27114587](https://pubmed.ncbi.nlm.nih.gov/27114587/) | 2016 | RCT | J Clin Oncol | AALL0232: dexamethasone and high-dose methotrexate improved outcome in high-risk B-ALL |
| [31030380](https://pubmed.ncbi.nlm.nih.gov/31030380/) | 2019 | Review | Drugs | Review of pegaspargase in ALL; longer circulation time and less frequent dosing than native asparaginase |
| [40109190](https://pubmed.ncbi.nlm.nih.gov/40109190/) | 2025 | Review | Haematologica | Expert consensus on preventing and managing asparaginase adverse events in adults with ALL |
| [37276451](https://pubmed.ncbi.nlm.nih.gov/37276451/) | 2023 | Cohort | Blood Adv | GIMEMA LAL1913: pegaspargase added to a risk-oriented adult ALL programme |
| [40858769](https://pubmed.ncbi.nlm.nih.gov/40858769/) | 2025 | Cohort | Ann Hematol | Pegaspargase tolerability in patients aged 55 or older treated with LAL1913 |
| [33907490](https://pubmed.ncbi.nlm.nih.gov/33907490/) | 2021 | Review | Blood Lymphat Cancer | Clinical utility of pegaspargase in children, adolescents and young adults with ALL |
| [34228505](https://pubmed.ncbi.nlm.nih.gov/34228505/) | 2021 | Clinical study | J Clin Oncol | DFCI 11-001: efficacy and toxicity of pegaspargase versus calaspargase pegol in childhood ALL |
| [14499708](https://pubmed.ncbi.nlm.nih.gov/14499708/) | 2003 | Review | Adv Drug Deliv Rev | Review of clinical studies of pegaspargase |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2578158 | Oncaspar | Pegaspargase | Inj 750 iu per ml, 5 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-pegaspargase-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Oncaspar, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> ONCASPAR is indicated as a component of antineoplastic combination therapy in patients with Acute Lymphoblastic Leukaemia (ALL).

Source: [Oncaspar — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/o/oncasparinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2578158; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-pegaspargase-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Enzyme-based antineoplastic (asparagine-depleting agent), used within multi-agent chemotherapy |
| Myelosuppression Risk | Please refer to the package insert warnings and precautions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Liver function, pancreatic enzymes/symptoms, triglycerides, glucose, coagulation parameters and signs of hypersensitivity (based on the toxicities reported in the literature) |
| Handling Protection | Please refer to the package insert warnings and precautions |

<!-- review:begin nz-pk-20261224-pegaspargase-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for pegaspargase. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "The mean maximum asparaginase activity (C max ) was reached at approximately 1 IU/mL (n=45-52) on Day 5 after a single IM injection. The mean half-life of absorption from the IM site was 1.7 days." |
| Distribution | "The mean volume of distribution at steady state was estimated to be 1.86 L/m 2 after a single IM injection and approximately 2 L after a single IV infusion based on non-compartmental analysis." |
| Elimination | "The mean elimination half-life was approximately 5.8 days following a single IM injection and 5.3 days following a single IV infusion. The clearance was 0.17 L/m 2 /day and 0.2 L/day, respectively, for a single IM and IV dose." |

Source: [DailyMed: Oncaspar (pegaspargase) prescribing information, Servier Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ac7b6a6f-6ddb-48c6-8088-d8a8e3fea6ce), label version 2026-11-27; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-pegaspargase-1 -->

## Safety Considerations

- **Reported toxicities (from the literature):** hepatotoxicity, pancreatitis, thrombosis, hypertriglyceridaemia, hyperglycaemia and hypersensitivity reactions. Risks appear higher in adults, particularly those aged 55 or older, and in obese patients.
- **Drug Interactions:** 100 interactions were recorded, all of those listed being Moderate severity. Examples include corticosteroids (hydrocortisone, dexamethasone, betamethasone, triamcinolone, budesonide), glucose-lowering drugs (metformin, acarbose, alogliptin, albiglutide, dulaglutide, canagliflozin, dapagliflozin, saxagliptin, chlorpropamide), acetylsalicylic acid, tetracyclines (doxycycline, tetracycline), clarithromycin, bupropion and chenodeoxycholic acid.

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Proceed with Guardrails**

**Rationale:**
The predicted indication is effectively the drug's original use, and it is backed by several large completed Phase 3 trials and RCTs in ALL where pegaspargase is part of the regimen.

<!-- review:begin nz-lic-20261106-pegaspargase-3 -->

> **Review correction (2026-11-06)**: Originally stated: "The predicted indication is effectively the drug's original use, and it is backed by several large completed Phase 3 trials and RCTs in ALL where pegaspargase is part of the regimen. The main limits are that its individual contribution cannot be separated from the combinations, and that the New Zealand licence is cancelled." Removed: it described the products as single-ingredient or combination products in a way that did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-pegaspargase-3 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications (currently unavailable, so formal safety screening cannot be completed)
- Detailed mechanism-of-action data from DrugBank
- A toxicity monitoring plan (liver, pancreas, lipids, glucose, coagulation, hypersensitivity), with extra caution in patients aged 55 or older

<!-- review:begin nz-lic-20261031-pegaspargase-2 -->

> **Review correction (2026-10-31)**: Originally stated: "Detailed mechanism-of-action data from DrugBank / Confirmation of product availability in New Zealand, since only a cancelled licence exists" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-pegaspargase-2 -->

**Note on other predictions:** Lymphoid neoplasm (L1 for the ALL component only; non-randomised data for other subtypes) could also proceed with guardrails, limited to ALL. Hodgkin lymphoma and blast-phase CML have only indirect evidence (L4) and should be held. CLL/SLL (including its subtypes), follicular lymphoma and methylcobalamin deficiency cblE have no trials or literature (L5) and no plausible asparagine-dependency rationale, so they should be held.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The only New Zealand licence has been cancelled, so product availability would need to be verified before any use" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-10-31 | Removed: "Confirmation of product availability in New Zealand, since only a cancelled licence exists" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "The main limits are that its individual contribution cannot be separated from the combinations, and that the New Zealand licence is cancelle" | Corrected | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action data is not available in the compiled data" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Oncaspar (pegaspargase) prescribing information, Servier Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ac7b6a6f-6ddb-48c6-8088-d8a8e3fea6ce) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Oncaspar (pegaspargase) prescribing information, Servier Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=ac7b6a6f-6ddb-48c6-8088-d8a8e3fea6ce) |
| 2026-12-24 | Registered trials for the predicted indications listed (4 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Oncaspar added as a quotation | Added a sourced section | [Oncaspar — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/o/oncasparinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

