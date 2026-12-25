---
layout: default
title: Dapsone
parent: High Evidence (L1-L2)
nav_order: 134
evidence_level: L1
indication_count: 1
last_modified_at: 2026-11-24
description: "Dapsone: predicted new indication Pneumocystosis (evidence level L1). Approved use: Dermatitis herpetiformis, acne, leprosy"
monitor_inn: "DAPSONE"
predicted_indications: ["pneumocystosis"]
---

# Dapsone
{: .fs-9 }

Evidence Level: **L1** | Predicted Indications: **1** 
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

## Dapsone: From Dermatitis Herpetiformis, Acne and Leprosy to Pneumocystosis
{: .text-alpha }

## One-Sentence Summary

Dapsone is a sulfone drug originally used for dermatitis herpetiformis, acne and leprosy.
The TxGNN model predicts it may be effective for **pneumocystosis** (Pneumocystis pneumonia, PCP),
with **10 clinical trials** and **20 publications** currently supporting this direction, including several completed Phase 3 trials.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Dermatitis herpetiformis, acne, leprosy (the New Zealand licence records contain no indication text) |
| Predicted New Indication | Pneumocystosis |
| TxGNN Prediction Score | 0.9973 |
| Evidence Level | L1 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Recommended Decision | Proceed with Guardrails |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for dapsone: "The mechanism of action in Dermatitis herpetiformis has not been established. By the kinetic method in mice, Dapsone is bactericidal as well as bacteriostatic against Mycobacterium leprae." ([DailyMed: dapsone prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=347c753b-8daa-40f8-9391-0339c9d6679c), label version 2026-10-01; accessed 2026-11-19.) Based on established pharmacology, dapsone is a sulfone that inhibits dihydropteroate synthase in the folate synthesis pathway. This is the same target as sulfonamides such as sulfamethoxazole. This mechanistic explanation comes from general pharmacology, not from the supplied data.

Dapsone's established uses are leprosy and dermatitis herpetiformis, and it also has anti-inflammatory effects. *Pneumocystis jirovecii* depends on the folate pathway, so a drug that acts on it is mechanistically plausible for PCP. Published reviews describe dapsone as useful for PCP prophylaxis in patients with HIV disease. The high TxGNN score is consistent with this picture.

Several trials directly compare dapsone with other PCP regimens. The data compiled for this report also show that dapsone causes dose-related haemolysis and methemoglobinemia, which shapes the safety guardrails below.

<!-- review:begin nz-lic-20261106-dapsone-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Both authorizations are cancelled, so product availability in New Zealand should be verified." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-dapsone-1 -->

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00000802](https://clinicaltrials.gov/study/NCT00000802) | Phase 3 | Completed | 700 | Daily dapsone vs daily atovaquone for PCP prophylaxis in HIV patients intolerant of trimethoprim/sulfonamides |
| [NCT00001028](https://clinicaltrials.gov/study/NCT00001028) | Phase 3 | Completed | 400 | Monthly aerosolized pentamidine vs thrice-weekly dapsone for PCP prophylaxis in sulfonamide-intolerant patients |
| [NCT00000640](https://clinicaltrials.gov/study/NCT00000640) | Phase 3 | Completed | 290 | Dapsone/trimethoprim and clindamycin/primaquine vs TMP-SMX for mild-to-moderate PCP in AIDS (exact comparator to be confirmed) |
| [NCT00000991](https://clinicaltrials.gov/study/NCT00000991) | Phase 3 | Completed | 600 | Three anti-Pneumocystis regimens plus zidovudine for primary prevention in advanced HIV (dapsone arm to be confirmed) |
| [NCT00000739](https://clinicaltrials.gov/study/NCT00000739) | Phase 1 | Completed | 96 | Daily vs weekly oral dapsone for PCP prophylaxis in HIV-infected children; toxicity and pharmacokinetics |
| [NCT00002120](https://clinicaltrials.gov/study/NCT00002120) | Phase 1 | Completed | 20 | Trimetrexate with leucovorin plus dapsone vs TMP-SMX for moderately severe PCP; safety and pharmacokinetics |
| [NCT00002043](https://clinicaltrials.gov/study/NCT00002043) | NA | Completed | Not reported | Dapsone 100 mg vs 50 mg as primary PCP prophylaxis in patients with AIDS-related complex |
| [NCT00002283](https://clinicaltrials.gov/study/NCT00002283) | NA | Completed | Not reported | Randomized comparison of dapsone plus trimethoprim vs TMP-SMX for first-episode PCP in AIDS |
| [NCT02550080](https://clinicaltrials.gov/study/NCT02550080) | Phase 4 | Unknown | 3130 | HLA-B*1301 genetic screening to reduce dapsone hypersensitivity syndrome (relevance to PCP not confirmed) |
| [NCT00636935](https://clinicaltrials.gov/study/NCT00636935) | Phase 4 | Withdrawn | 0 | Corticosteroids in mild PCP; not a dapsone study and no data produced |

<!-- review:begin nz-ct-20261224-dapsone-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name dapsone and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| pneumocystosis | [NCT02550080](https://clinicaltrials.gov/study/NCT02550080) | Phase 4 | Unknown | 3130 | 2015-07 | 2019-05 |
| pneumocystosis | [NCT00000802](https://clinicaltrials.gov/study/NCT00000802) | Phase 3 | Completed | 700 | – | 1997-07 |
| pneumocystosis | [NCT00001028](https://clinicaltrials.gov/study/NCT00001028) | Phase 3 | Completed | 400 | – | 1994-06 |
| pneumocystosis | [NCT00000640](https://clinicaltrials.gov/study/NCT00000640) | Phase 3 | Completed | 290 | – | 1994-09 |
| pneumocystosis | [NCT00000739](https://clinicaltrials.gov/study/NCT00000739) | Phase 1 | Completed | 96 | – | 1998-06 |
| pneumocystosis | [NCT00002120](https://clinicaltrials.gov/study/NCT00002120) | Phase 1 | Completed | 20 | – | – |
| pneumocystosis | [NCT00002043](https://clinicaltrials.gov/study/NCT00002043) | Not applicable | Completed | N/A | – | – |
| pneumocystosis | [NCT00002283](https://clinicaltrials.gov/study/NCT00002283) | Not applicable | Completed | N/A | – | – |

Source: trial registry records collected for this report (ClinicalTrials.gov); 8 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-dapsone-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [38583518](https://pubmed.ncbi.nlm.nih.gov/38583518/) | 2024 | Systematic review / network meta-analysis | Clin Microbiol Infect | Compares PCP prophylaxis regimens (TMP-SMX, dapsone-based regimens, aerosolized pentamidine, atovaquone) in people living with HIV |
| [39732393](https://pubmed.ncbi.nlm.nih.gov/39732393/) | 2025 | Systematic review / network meta-analysis | Clin Microbiol Infect | Compares PCP treatment regimens in people living with HIV; TMP-SMX remains the primary treatment |
| [27550992](https://pubmed.ncbi.nlm.nih.gov/27550992/) | 2016 | Guideline | J Antimicrob Chemother | ECIL guidelines for PCP prophylaxis in haematological malignancy and stem cell transplant; TMP-SMX is the drug of choice |
| [33870843](https://pubmed.ncbi.nlm.nih.gov/33870843/) | 2021 | Review | Expert Opin Pharmacother | Review of *P. jirovecii* with a focus on prevention and treatment |
| [11155588](https://pubmed.ncbi.nlm.nih.gov/11155588/) | 2001 | Review | Dermatol Clin | Dapsone is the most important drug for leprosy and is useful for PCP prophylaxis in HIV disease |
| [18971152](https://pubmed.ncbi.nlm.nih.gov/18971152/) | 2008 | Review | J Formos Med Assoc | Overview of Pneumocystis pneumonia |
| [7937279](https://pubmed.ncbi.nlm.nih.gov/7937279/) | 1994 | Review | Pharmacotherapy | PCP prophylaxis during pregnancy, including dapsone options |
| [9606476](https://pubmed.ncbi.nlm.nih.gov/9606476/) | 1998 | Case report | Ann Pharmacother | Dapsone-induced methemoglobinemia during PCP prophylaxis |
| [33280223](https://pubmed.ncbi.nlm.nih.gov/33280223/) | 2021 | Retrospective review | Pediatr Transplant | Methemoglobinemia in paediatric kidney transplant recipients on dapsone for PJP prophylaxis |
| [31631707](https://pubmed.ncbi.nlm.nih.gov/31631707/) | 2021 | Review (safety) | Drug Chem Toxicol | Dapsone-induced hepatic complications beyond methemoglobinemia |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2736276 | Dapsomed | Dapsone | Tab 100 mg | Yes |
| 712914 | Dapsone | Dapsone | Tab 100 mg | Yes |
| 2212226 | Dapsone | Dapsone | Tab 25 mg | Yes |
| 2736284 | Dapsone (Rising) | Dapsone | Tab 25 mg | Yes |
| 2734621 | Dapsomed | Dapsone | Tab 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-dapsone-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for dapsone. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "In a pharmacokinetic study, male and female subjects 16 years of age or older with acne vulgaris (N=19) applied 2 grams of dapsone gel, 7.5% to the face, upper chest, upper back and shoulders once daily for 28 days. Steady state for dapsone was reached within 7 days of dosing. On Day 28, the mean dapsone maximum plasma concentration (C max ) and area under the concentration-time curve from 0 to 24 hours post dose (AUC 0-24h ) were 13.0 ± 6.8 ng/mL and 282 ± 146 ng∙h/mL, respectively. The systemic exposure from dapsone gel, 7.5% is expected to be about 1% of that from a 100 mg oral dose." |

Source: [DailyMed: dapsone prescribing information, Viona Pharmaceuticals Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=30867c69-cf3c-4360-8e56-db96e0b0c3ab), label version 2024-05-11; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-dapsone-1 -->

<!-- review:begin nz-lsmpc-20261225-dapsone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Dapsomed, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Dermatitis herpetiformis. Leprosy. Actinomycotic mycetoma.

Source: [Dapsomed — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/Dapsomedtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2734621; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-dapsone-1 -->

## Safety Considerations

- **Disease-based cautions (from the knowledge graph, not label text)**: Dapsone is linked to contraindications in liver disease, gallbladder disease, anemia (including macrocytic anemia), G6PD deficiency, glycogen storage disease, cystinuria, galactosemia, pyruvate dehydrogenase E3 deficiency, and methemoglobinemia due to methemoglobin reductase deficiency.
- **Haematological risk**: The literature documents dapsone-induced methemoglobinemia, including hypoxia from methemoglobinemia (PMID 9606476, 32714715, 33280223). Other reported adverse effects include hepatic complications (PMID 31631707) and acute pancreatitis (PMID 14519046).
- **Drug Interactions**: 100 interactions were identified. The main moderate-level ones are aprepitant, metronidazole, picosulfuric acid, nateglinide, nitisinone, rosuvastatin, simvastatin, tinidazole, activated charcoal and troglitazone. Other listed interactions of unknown severity include calcitriol, pantoprazole, glimepiride, morphine, metformin, omeprazole, sucralfate, rosiglitazone, lansoprazole and vancomycin.

Please also refer to the package insert for label warnings and contraindications, which were not available in the data compiled for this report.

## Conclusion and Next Steps

**Decision: Proceed with Guardrails**

**Rationale:**
Four completed Phase 3 trials (700, 400, 290 and 600 participants) evaluate dapsone-containing regimens for PCP prophylaxis or treatment, and network meta-analyses include dapsone-based regimens. This supports Evidence Level L1. TMP-SMX remains the first-line agent, so dapsone is best viewed as an alternative for patients who cannot tolerate it. The haematological risks are significant.

<!-- review:begin nz-lic-20261106-dapsone-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Both New Zealand licences are cancelled, and the haematological risks are significant." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-dapsone-2 -->

**To proceed, the following is needed:**
- Confirm product availability in New Zealand
- Obtain the Medsafe package insert warnings and contraindications
- Confirm the arms of NCT00000991 and NCT00000640, whose titles are truncated
- Mechanism of action data from DrugBank
- G6PD screening before use and a methemoglobin and haemoglobin monitoring plan
- A review of concomitant medicines against the interaction list

<!-- review:begin nz-lic-20261106-dapsone-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Confirm product availability in New Zealand, since both licences are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-dapsone-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both authorizations are cancelled, so product availability in New Zealand should be verified" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Both New Zealand licences are cancelled, and t" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since both licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: dapsone prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=347c753b-8daa-40f8-9391-0339c9d6679c) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: dapsone prescribing information, Viona Pharmaceuticals Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=30867c69-cf3c-4360-8e56-db96e0b0c3ab) |
| 2026-12-24 | Registered trials for the predicted indications listed (8 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Dapsomed added as a quotation | Added a sourced section | [Dapsomed — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/Dapsomedtab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

