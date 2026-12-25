---
layout: default
title: Posaconazole
parent: Model Prediction Only (L5)
nav_order: 372
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-24
description: "Posaconazole: predicted new indication Pneumocystosis (evidence level L5). Approved use: Fungal infections (chromomycosis, coccidioidomycosis, aspergillosis…"
monitor_inn: "POSACONAZOLE"
predicted_indications: ["pneumocystosis"]
---

# Posaconazole
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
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

## Posaconazole: From Invasive Fungal Infections to Pneumocystosis
{: .text-alpha }

## One-Sentence Summary

Posaconazole is a triazole antifungal originally used for fungal infections such as aspergillosis, candidiasis, histoplasmosis and sporotrichosis.
The TxGNN model predicts it may be effective for **pneumocystosis**, but this is a model prediction only, with **1 clinical trial** (of a different drug) and **5 publications** (none directly testing posaconazole in this disease).
Mechanistically the prediction is doubtful, and the evidence does not support it.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Fungal infections (chromomycosis, coccidioidomycosis, aspergillosis, candidiasis, histoplasmosis, sporotrichosis, fusariosis, mycetoma and others) |
| Predicted New Indication | Pneumocystosis |
| TxGNN Prediction Score | 0.9977 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for posaconazole: "Posaconazole is an azole antifungal agent. […] Posaconazole blocks the synthesis of ergosterol, a key component of the fungal cell membrane, through the inhibition of cytochrome P-450 dependent enzyme lanosterol 14α-demethylase responsible for the conversion of lanosterol to ergosterol in the fungal cell membrane. This results in an accumulation of methylated sterol precursors and a depletion of ergosterol within the cell membrane thus weakening the structure and function of the fungal cell membrane." ([DailyMed: Noxafil (posaconazole) prescribing information, Merck Sharp & Dohme LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b073b082-7b57-4423-8c06-4fd4263d6f84), label version 2026-02-13; accessed 2026-11-19.) Posaconazole belongs to the triazole antifungal class. Triazoles generally inhibit fungal lanosterol 14-alpha-demethylase (CYP51), which blocks ergosterol synthesis in the fungal cell membrane.

The link to pneumocystosis is weak. *Pneumocystis jirovecii* has very little ergosterol in its membrane and relies mainly on cholesterol and other sterols, so the azole target is largely absent or not functionally relevant. The high TxGNN score most likely reflects the drug's general antifungal class association rather than a true mechanistic fit. This could not be verified from the available data.

Posaconazole is established for prevention and treatment of invasive mould and yeast infections, but that does not carry over to Pneumocystis.

## Clinical Trial Evidence

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT04368559](https://clinicaltrials.gov/study/NCT04368559) | Phase 3 | Completed | 602 | Rezafungin (an echinocandin, not posaconazole) versus the standard antimicrobial regimen to prevent invasive fungal diseases after allogeneic blood and marrow transplantation. It gives context for antifungal prophylaxis only, not direct evidence for posaconazole in pneumocystosis. |

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [26901377](https://pubmed.ncbi.nlm.nih.gov/26901377/) | 2016 | Review | Swiss Med Wkly | Overview of invasive candidiasis, aspergillosis, cryptococcosis and Pneumocystis pneumonia. It notes that mould-active posaconazole prophylaxis reduced invasive fungal disease in high-risk haemato-oncological patients. |
| [41232547](https://pubmed.ncbi.nlm.nih.gov/41232547/) | 2026 | Guideline | Lancet Infect Dis | British Society for Medical Mycology 2025 update on diagnosis of serious fungal diseases. It addresses diagnosis, not posaconazole treatment. |
| [41362140](https://pubmed.ncbi.nlm.nih.gov/41362140/) | 2025 | Guideline | Zhonghua Jie He He Hu Xi Za Zhi | Chinese guidelines for diagnosis and management of invasive pulmonary fungal diseases. |
| [21973267](https://pubmed.ncbi.nlm.nih.gov/21973267/) | 2011 | Review | Clin Pharmacokinet | Penetration of antifungal and other anti-infective agents into pulmonary epithelial lining fluid. |
| [35596686](https://pubmed.ncbi.nlm.nih.gov/35596686/) | 2022 | Retrospective cohort | Transplant Infect Dis | Infectious complications of acute graft-versus-host disease after liver transplantation. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2645181 | Devatis | Posaconazole | Oral liq 40 mg per ml | Yes |
| 2631008 | Posaconazole Juno | Posaconazole | Tab modified-release 100 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-posaconazole-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for posaconazole. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Absorption of Noxafil Delayed-Release Tablets When given orally in healthy volunteers, Noxafil delayed-release tablets are absorbed with a median T max of 4 to 5 hours. Steady-state plasma concentrations are attained by Day 6 at the 300 mg dose (once daily after twice daily loading dose at Day 1)." |
| Distribution | "The mean volume of distribution of posaconazole after intravenous solution administration was 261 L and ranged from 226-295 L between studies and dose levels. Posaconazole is highly bound to human plasma proteins (>98%), predominantly to albumin." |
| Excretion | "Following administration of Noxafil oral suspension, posaconazole is predominantly eliminated in the feces (71% of the radiolabeled dose up to 120 hours) with the major component eliminated as parent drug (66% of the radiolabeled dose). Renal clearance is a minor elimination pathway, with 13% of the radiolabeled dose excreted in urine up to 120 hours (&lt;0.2% of the radiolabeled dose is parent drug)." |

Source: [DailyMed: Noxafil (posaconazole) prescribing information, Merck Sharp & Dohme LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b073b082-7b57-4423-8c06-4fd4263d6f84), label version 2026-02-13; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-posaconazole-1 -->

<!-- review:begin nz-lsmpc-20261225-posaconazole-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Posaconazole JUNO, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Posaconazole JUNO is indicated for use in the treatment of the following invasive fungal infections in patients 18 years of age or older:
> • Invasive aspergillosis in patients with disease that is refractory to, or are intolerant of, amphotericin B, itraconazole or voriconazole.
> • Oesophageal candidiasis or candidemia in patients with disease that is refractory to, or who are intolerant of, amphotericin B, fluconazole or itraconazole.
> • Fusariosis, zygomycosis, cryptococcosis, chromoblastomycosis, and mycetoma in patients with disease refractory to other therapy, or patients who are intolerant of other therapy.
> • Coccidioidomycosis.

Source: [Posaconazole JUNO — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/posaconazolejunotab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2631008; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-posaconazole-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were identified in total. The 20 listed in the data compiled for this report include:
  - **Major**: loperamide, triamcinolone, budesonide
  - **Moderate**: famotidine, ranitidine, cimetidine, omeprazole, rabeprazole, hydrocortisone, dexamethasone, betamethasone, aprepitant, clarithromycin, saxagliptin, bisacodyl, picosulfuric acid, polyethylene glycol (3350 with electrolytes), and nasal and ophthalmic corticosteroid forms

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on the model score alone (L5). The only trial found tests a different drug, and no literature directly supports posaconazole in pneumocystosis. Pneumocystis lacks the main azole target, ergosterol, so the high score is probably a class-association artefact.

<!-- review:begin nz-lic-20261106-posaconazole-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Pneumocystis lacks the main azole target, ergosterol, so the high score is probably a class-association artefact. Both New Zealand authorizations are cancelled." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-posaconazole-1 -->

**To proceed, the following is needed:**
- Direct preclinical or clinical evidence of posaconazole activity against *Pneumocystis*
- Mechanism of action data and confirmation of a plausible target
- Package insert warnings and contraindications (a blocking gap for safety screening)
- Clarification of New Zealand availability
- A review of the interaction profile for the intended patient population

<!-- review:begin nz-lic-20261106-posaconazole-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of New Zealand availability, since both authorizations are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-posaconazole-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both New Zealand authorizations are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since both authorizations are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Noxafil (posaconazole) prescribing information, Merck Sharp & Dohme LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b073b082-7b57-4423-8c06-4fd4263d6f84) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Noxafil (posaconazole) prescribing information, Merck Sharp & Dohme LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b073b082-7b57-4423-8c06-4fd4263d6f84) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Posaconazole JUNO added as a quotation | Added a sourced section | [Posaconazole JUNO — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/p/posaconazolejunotab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

